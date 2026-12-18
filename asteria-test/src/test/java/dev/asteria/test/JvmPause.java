package dev.asteria.test;

import com.sun.jdi.Bootstrap;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.VMDisconnectedException;
import com.sun.jdi.ObjectReference;
import com.sun.jdi.IntegerValue;
import com.sun.jdi.connect.AttachingConnector;
import com.sun.jdi.connect.Connector;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.request.EventRequest;
import com.sun.jdi.request.BreakpointRequest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Controls the actual child VM through its loopback JDWP socket. */
public final class JvmPause implements AutoCloseable {
    private final VirtualMachine vm;
    private boolean suspended;
    private boolean closed;
    private BreakpointRequest breakpoint;
    private final List<BreakpointRequest> heldMethods = new ArrayList<>();

    private JvmPause(VirtualMachine vm) {
        this.vm = vm;
    }

    public static JvmPause attach(int debugPort) throws Exception {
        AttachingConnector connector = Bootstrap.virtualMachineManager().attachingConnectors().stream()
                .filter(candidate -> candidate.name().equals("com.sun.jdi.SocketAttach"))
                .findFirst().orElseThrow(() -> new IllegalStateException("JDI SocketAttach unavailable"));
        Map<String, Connector.Argument> arguments = connector.defaultArguments();
        arguments.get("hostname").setValue("127.0.0.1");
        arguments.get("port").setValue(Integer.toString(debugPort));
        arguments.get("timeout").setValue("5000");
        return new JvmPause(connector.attach(arguments));
    }

    public synchronized void suspend() {
        if (closed) {
            throw new IllegalStateException("JDI connection closed");
        }
        if (!suspended) {
            vm.suspend();
            suspended = true;
        }
    }

    public synchronized void resume() {
        if (suspended) {
            vm.resume();
            suspended = false;
        }
    }

    /** Arms an all-thread method-entry barrier, without changing the child production application. */
    public synchronized void breakAtMethod(String className, String methodName) {
        breakAtMethod(className, methodName, null);
    }

    /** Match a JVM descriptor when the child has multiple overloads of a method. */
    public synchronized void breakAtMethod(String className, String methodName, String descriptor) {
        if (breakpoint != null || closed) {
            throw new IllegalStateException("Breakpoint already armed or debugger closed");
        }
        breakpoint = methodBreakpoint(className, methodName, descriptor, EventRequest.SUSPEND_ALL);
    }

    /** Holds independent activation threads while another thread reaches the committed-claim barrier. */
    public synchronized void holdMethod(String className, String methodName) {
        heldMethods.add(methodBreakpoint(className, methodName, null, EventRequest.SUSPEND_EVENT_THREAD));
    }

    /** Acknowledges a held method entry without suspending independent child threads. */
    public void awaitHeldMethod(String methodName, Duration timeout) throws Exception {
        List<BreakpointRequest> requested;
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("JDI connection closed");
            }
            requested = heldMethods.stream()
                    .filter(request -> methodName.equals(request.location().method().name())).toList();
        }
        if (requested.isEmpty()) {
            throw new IllegalArgumentException("No held method armed: " + methodName);
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            EventSet events = vm.eventQueue().remove(Math.max(1,
                    Math.min(500, Duration.ofNanos(deadline - System.nanoTime()).toMillis())));
            if (events == null) {
                continue;
            }
            if (events.stream().anyMatch(event -> event instanceof BreakpointEvent
                    && requested.contains(event.request()))) {
                // Only this event thread remains held. close() detaches and releases it.
                return;
            }
            if (events.stream().noneMatch(event -> heldMethods.contains(event.request()))) {
                events.resume();
            }
        }
        throw new AssertionError("Child did not enter held " + methodName + " within " + timeout);
    }

    private BreakpointRequest methodBreakpoint(String className, String methodName, String descriptor, int policy) {
        var type = vm.classesByName(className).stream().findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Child class is not loaded: " + className));
        var methods = descriptor == null ? type.methodsByName(methodName) : type.methodsByName(methodName, descriptor);
        var method = methods.stream().findFirst().orElseThrow(() -> new IllegalArgumentException(
                "No child method: " + className + "." + methodName + (descriptor == null ? "" : descriptor)));
        BreakpointRequest request = vm.eventRequestManager().createBreakpointRequest(method.location());
        request.setSuspendPolicy(policy);
        request.enable();
        return request;
    }

    /** Returns only after the requested method has been entered with every child thread stopped. */
    public void awaitMethod(String methodName, Duration timeout) throws Exception {
        awaitMethod(methodName, timeout, -1, null, 0, 0);
    }

    /** Resumes the first method entry and stops its next cycle using the same breakpoint. */
    public void awaitNextMethodCycle(String methodName, Duration timeout) throws Exception {
        awaitMethod(methodName, timeout, -1, null, 0, 1);
    }

    /** Stops the second bounded batch after the first batch's transaction has committed. */
    public void awaitNextBucketBatch(String methodName, Duration timeout, int scopeArgument, int bucketId)
            throws Exception {
        awaitMethod(methodName, timeout, scopeArgument, "bucketId", bucketId, 1);
    }

    private void awaitMethod(String methodName, Duration timeout, int argument, String field, int expected, int skipMatches)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            EventSet events = vm.eventQueue().remove(Math.max(1,
                    Math.min(500, Duration.ofNanos(deadline - System.nanoTime()).toMillis())));
            if (events == null) {
                continue;
            }
            boolean found = false;
            for (var event : events) {
                if (event instanceof BreakpointEvent entered && entered.request().equals(breakpoint)
                        && methodName.equals(entered.location().method().name())) {
                    if (argument < 0) {
                        found = true;
                    } else {
                        ObjectReference scope = (ObjectReference) entered.thread().frame(0).getArgumentValues().get(argument);
                        var value = (IntegerValue) scope.getValue(scope.referenceType().fieldByName(field));
                        found = value.value() == expected;
                    }
                }
            }
            if (found && skipMatches-- > 0) {
                events.resume();
                continue;
            }
            if (found) {
                synchronized (this) {
                    suspended = true;
                    breakpoint.disable();
                }
                return;
            }
            if (events.stream().anyMatch(event -> heldMethods.contains(event.request()))) {
                // Leave this event thread stopped; the independent claim thread may continue to COMMIT.
                continue;
            }
            events.resume();
        }
        throw new AssertionError("Child did not enter " + methodName + " within " + timeout);
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        try {
            resume();
        } catch (VMDisconnectedException ignored) {
            // The child has already exited.
        } finally {
            closed = true;
            try {
                vm.dispose();
            } catch (VMDisconnectedException ignored) {
                // Detachment is unnecessary after the child exits.
            }
        }
    }
}
