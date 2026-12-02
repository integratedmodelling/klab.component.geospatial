package org.integratedmodelling.geospatial.library;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import org.hortonmachine.gears.libs.monitor.DummyProgressMonitor;
import org.integratedmodelling.klab.api.actors.RuntimeAgent;
import org.integratedmodelling.klab.runtime.kactors.AgentScope;
import org.integratedmodelling.klab.runtime.kactors.RuntimeAgentBase;

/** An OMS invocation has its own monitor, worker and cancellation state. */
final class HMOperation extends DummyProgressMonitor {
  @FunctionalInterface interface Work<T> { T run(HMOperation monitor) throws Exception; }
  private final RuntimeAgent.Scope caller;
  private volatile boolean cancelled;

  private HMOperation(RuntimeAgent.Scope caller) { this.caller = caller; }

  @Override public boolean isCanceled() {
    return cancelled || caller.isDone() || Thread.currentThread().isInterrupted();
  }

  @Override public void setCanceled(boolean value) { cancelled = value; }

  void check() {
    if (isCanceled()) throw new CancellationException("HortonMachine operation cancelled");
  }

  @Override public void worked(int units) { check(); }

  static Runnable own(RuntimeAgent.Scope scope, Runnable cleanup) {
    var pending = new java.util.concurrent.atomic.AtomicReference<>(cleanup);
    if (scope.getAgent() instanceof RuntimeAgentBase agent) agent.onTermination(() -> {
      var close = pending.getAndSet(null);
      if (close != null) close.run();
    });
    return () -> pending.set(null);
  }

  static <T> CompletableFuture<T> submit(RuntimeAgent.Scope caller, Work<T> work) {
    var monitor = new HMOperation(caller);
    var result = new CompletableFuture<T>();
    var thread = Thread.ofVirtual().name("hortonmachine").unstarted(() -> {
      try {
        monitor.check();
        var value = work.run(monitor);
        if (monitor.isCanceled()) result.cancel(false);
        if (!result.complete(value) && value instanceof AutoCloseable handle) handle.close();
      } catch (CancellationException cancelled) {
        result.cancel(false);
      } catch (Throwable failure) {
        if (monitor.isCanceled()) result.cancel(false);
        else result.completeExceptionally(failure);
      }
    });
    result.whenComplete((value, error) -> {
      if (result.isCancelled()) {
        monitor.setCanceled(true);
        thread.interrupt();
      }
    });
    if (caller instanceof AgentScope scope) {
      // The worker retains an unfinished result. A completed result may hold a large raster.
      var pending = new java.lang.ref.WeakReference<>(result);
      scope.disposeWith(() -> {
        var future = pending.get();
        if (future != null) future.cancel(true);
      });
    }
    thread.start();
    return result;
  }
}
