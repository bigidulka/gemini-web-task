// mozjs_bridge.cpp: bind the ported SpiderMonkey shim to the Rust host callbacks.
#include "mozjs.h"

extern "C" bool mozjs_rust_native(uintptr_t id, int32_t native, mz_call* call);

extern "C" bool mozjs_bridge_native(uintptr_t id, int32_t native, mz_call* call) {
  return mozjs_rust_native(id, native, call);
}
