package com.futo.platformplayer.engine

import com.caoccao.javet.interop.V8Host
import com.caoccao.javet.interop.V8Runtime
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import java.util.concurrent.ConcurrentLinkedQueue

object V8RuntimePool {
    private val pool = ConcurrentLinkedQueue<V8Runtime>()
    private const val MAX_SIZE = 3
    private val scope = CoroutineScope(Dispatchers.IO)

    init {
        prewarm()
    }

    fun prewarm() {
        scope.launch {
            fillPool()
        }
    }

    private fun fillPool() {
        try {
            val host = V8Host.getV8Instance()
            val options = host.jsRuntimeType.getRuntimeOptions()
            while (pool.size < MAX_SIZE) {
                val runtime: V8Runtime = host.createV8Runtime(options)
                pool.offer(runtime)
            }
        } catch (e: Exception) {
            // Log or ignore initialization/creation failures in background
        }
    }

    fun acquire(pluginId: String): V8Runtime? {
        val runtime = pool.poll()
        scope.launch {
            fillPool()
        }
        return runtime
    }

    fun release(pluginId: String, runtime: V8Runtime) {
        // Since the runtime has run scripts, it is dirty. Close it to avoid state leakage and JVM crashes.
        try {
            if (!runtime.isClosed) {
                runtime.close()
            }
        } catch (e: Exception) {
            // Ignore close exceptions
        }
    }
}
