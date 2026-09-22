package com.futo.platformplayer.engine

import com.caoccao.javet.exceptions.JavetException
import com.caoccao.javet.interop.V8Host
import com.caoccao.javet.interop.V8Runtime
import com.futo.platformplayer.logging.Logger
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * Keeps a small number of freshly created, unused V8 runtimes ready, so that starting a plugin
 * does not pay isolate creation on the thread that wants the plugin.
 *
 * This is a pre-warm cache, not a reuse pool. A runtime that has executed a plugin script holds
 * that script's globals, and the only way to clear them (V8Runtime.resetContext) also invalidates
 * the objects V8Plugin binds into the global scope. A used runtime is therefore always closed by
 * V8Plugin.stop() and never comes back here. Pre-warming is the part of the win that is safe to
 * take: it moves isolate creation off the calling thread without sharing state between plugins.
 *
 * Loading the plugin script is the larger cost and is not avoidable here, as Javet 4.1.5 exposes
 * no startup snapshot API to preload it.
 */
object V8RuntimePool {
    private val TAG = "V8RuntimePool";

    /**
     * How many runtimes to keep warm. Each idle runtime is a live V8 isolate holding native
     * memory, so this buys latency for the next single plugin start and deliberately does not try
     * to cover bulk startup. Concurrent starts beyond this create their own runtime, exactly as
     * they did before the pool existed.
     */
    private const val POOL_SIZE = 1;

    private val _scope = CoroutineScope(SupervisorJob() + Dispatchers.IO);
    private val _pool = ConcurrentLinkedQueue<V8Runtime>();
    //Runtimes pooled or currently being created, so concurrent fills cannot overshoot POOL_SIZE
    private val _provisioned = AtomicInteger(0);
    private val _warnedFailure = AtomicBoolean(false);

    /**
     * Starts filling the pool in the background. Safe to call repeatedly and from any thread.
     */
    fun prewarm() {
        _scope.launch { fill(); };
    }

    /**
     * Returns a pre-warmed runtime, or null if none was ready. Null is not an error: the caller
     * creates its own runtime exactly as it would have without the pool.
     */
    fun acquire(): V8Runtime? {
        val runtime = _pool.poll();
        if (runtime != null)
            _provisioned.decrementAndGet();
        prewarm();
        return runtime;
    }

    /**
     * Closes every runtime currently held warm, for app teardown.
     */
    fun drain() {
        while (true) {
            val runtime = _pool.poll() ?: break;
            _provisioned.decrementAndGet();
            closeQuietly(runtime);
        }
    }

    private fun fill() {
        while (true) {
            val provisioned = _provisioned.get();
            if (provisioned >= POOL_SIZE)
                return;
            if (!_provisioned.compareAndSet(provisioned, provisioned + 1))
                continue;

            var runtime: V8Runtime? = null;
            try {
                val host = V8Host.getV8Instance();
                runtime = host.createV8Runtime(host.jsRuntimeType.getRuntimeOptions());
                if (!host.isIsolateCreated)
                    throw IllegalStateException("Isolate not created");
                _pool.offer(runtime);
                _warnedFailure.set(false);
            }
            catch (ex: Throwable) {
                _provisioned.decrementAndGet();
                runtime?.let { closeQuietly(it) };
                //Pre-warming is optional. If V8 is not ready yet (native library still loading, or
                //out of memory) callers simply create their own runtime, and the next acquire
                //retries. Warn once per failure streak so a permanently broken pool stays visible
                //without spamming the log on every acquire.
                if (_warnedFailure.compareAndSet(false, true))
                    Logger.w(TAG, "Failed to pre-warm a V8 runtime, creating them on demand instead", ex);
                return;
            }
        }
    }

    private fun closeQuietly(runtime: V8Runtime) {
        try {
            if (!runtime.isClosed && !runtime.isDead)
                runtime.close();
        }
        catch (ex: JavetException) {
            Logger.w(TAG, "Failed to close pooled V8 runtime", ex);
        }
    }
}
