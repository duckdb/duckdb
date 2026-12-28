"""Loaded inside GDB by the MinGW A/B probe, not a standalone Python program."""

import json
import re

import gdb


MAX_NATIVE_HITS = 4000
known = {}
breakpoints = []
addresses = set()
native_hits = 0
sampling = False
cross_runtime = False


def emit(label, **fields):
    print(label + " " + json.dumps(fields), flush=True)


def module_at(address):
    return gdb.solib_name(address) or gdb.current_progspace().filename or "<unknown>"


def pointer_at(address):
    return int.from_bytes(bytes(gdb.selected_inferior().read_memory(address, 8)), "little")


class SampleBreakpoint(gdb.Breakpoint):
    def __init__(self, address, operation, kind):
        super().__init__("*0x%x" % address, internal=True)
        self.operation = operation
        self.kind = kind

    def stop(self):
        global sampling, native_hits, cross_runtime
        try:
            slot = int(gdb.parse_and_eval("$rcx"))
            module = module_at(int(gdb.parse_and_eval("$pc")))
            if self.kind == "filter":
                # In these pre-fix binaries the lock is the first data member.
                # Confirm its native pointer when a matching rwlock call follows.
                if self.operation.endswith("Reset()") or slot not in known:
                    known[slot] = {"native": None, "modules": set(), "seen": set()}
                    emit("PROBE_FILTER", slot=hex(slot), operation=self.operation, module=module)
                if not sampling:
                    sampling = True
                    for bp in breakpoints:
                        if bp.kind == "native":
                            bp.enabled = True
                return False
            if not sampling:
                return False
            native_hits += 1
            if native_hits > MAX_NATIVE_HITS:
                emit("PROBE_SAMPLE_LIMIT", hits=native_hits)
                for bp in breakpoints:
                    bp.enabled = False
                return True
            if self.operation == "rwl_ref_destroy":
                known.pop(slot, None)
                if not known:
                    sampling = False
                    for bp in breakpoints:
                        if bp.kind == "native":
                            bp.enabled = False
                return False
            state = known.get(slot)
            if state is None:
                return False
            native = pointer_at(slot)
            if native == 0 or native >= (1 << 63):
                return False
            if state["native"] is not None and state["native"] != native:
                # Do not combine observations across native object lifetimes.
                known.pop(slot, None)
                return False
            state["native"] = native
            identity = (module, self.operation)
            if identity not in state["seen"]:
                state["seen"].add(identity)
                state["modules"].add(module)
                emit("PROBE_NATIVE_SAMPLE", slot=hex(slot), native=hex(native), operation=self.operation, module=module)
            if len(state["modules"]) > 1:
                cross_runtime = True
                emit("PROBE_CROSS_RUNTIME", slot=hex(slot), native=hex(native), modules=sorted(state["modules"]))
                return True
        except (gdb.error, RuntimeError) as error:
            emit("PROBE_SAMPLE_ERROR", operation=self.operation, error=str(error))
            self.enabled = False
        return False


def add_breakpoint(address, operation, kind):
    if address not in addresses:
        addresses.add(address)
        breakpoint = SampleBreakpoint(address, operation, kind)
        breakpoint.enabled = kind == "filter" or sampling
        breakpoints.append(breakpoint)
        emit("PROBE_BREAKPOINT", address=hex(address), operation=operation, module=module_at(address))


def discover(event=None):
    if not PROBE_SAMPLE:
        return
    if event is not None:
        filename = event.new_objfile.filename.lower()
        if not filename.endswith((".exe", ".duckdb_extension")):
            return
    try:
        # Core has COFF function symbols but no C++ locals in this release build.
        functions = gdb.execute("info functions duckdb::DynamicFilterData::", to_string=True)
        for line in functions.splitlines():
            match = re.match(r"\s*(0x[0-9a-fA-F]+)\s+(.*)", line)
            if match and any(name in match[2] for name in ("::Reset()", "::SetValue(")):
                add_breakpoint(int(match[1], 16), match[2], "filter")
        # Unlike core, the saved winpthreads objects contain native debug symbols.
        for name in ("rwl_ref", "rwl_unref", "rwl_ref_unlock", "rwl_ref_destroy"):
            for symbol in gdb.lookup_static_symbols(name):
                try:
                    add_breakpoint(int(symbol.value().address), name, "native")
                except gdb.error as error:
                    emit("PROBE_SYMBOL_UNAVAILABLE", operation=name, error=str(error))
    except gdb.error as error:
        emit("PROBE_DISCOVERY_ERROR", error=str(error))


class ExitBreakpoint(gdb.Breakpoint):
    def stop(self):
        try:
            return int(gdb.parse_and_eval("$ecx")) != 0
        except gdb.error:
            return True


def report_stop():
    if not gdb.selected_inferior().threads():
        emit("PROBE_EXITED", cross_runtime_sample=cross_runtime)
        return
    emit("PROBE_STOPPED", cross_runtime_sample=cross_runtime, native_hits=native_hits)
    gdb.execute("bt 30")
    gdb.execute("info sharedlibrary")
    frame = gdb.newest_frame()
    while frame:
        name = frame.name() or ""
        if name.startswith("rwl_") or name.startswith("pthread_rwlock_"):
            frame.select()
            emit("PROBE_LOCK_FRAME", operation=name, module=module_at(frame.pc()))
            for expression in ("rwl", "*rwl", "((rwlock_t *)*rwl)->busy", "((rwlock_t *)*rwl)->valid", "&rwl_global"):
                try:
                    emit("PROBE_LOCK_VALUE", expression=expression, value=str(gdb.parse_and_eval(expression)))
                except gdb.error as error:
                    emit("PROBE_LOCK_UNAVAILABLE", expression=expression, error=str(error))
        frame = frame.older()
    for name in ("rwl_global", "cond_locked"):
        for symbol in gdb.lookup_static_symbols(name):
            try:
                emit(
                    "PROBE_RUNTIME_GLOBAL",
                    name=name,
                    module=symbol.symtab.objfile.filename,
                    address=str(symbol.value().address),
                )
            except gdb.error as error:
                emit("PROBE_GLOBAL_UNAVAILABLE", name=name, error=str(error))
    if not PROBE_SAMPLE:
        gdb.execute("thread apply all bt 12")


ExitBreakpoint("exit", internal=True)
gdb.Breakpoint("abort", internal=True)
gdb.events.new_objfile.connect(discover)
discover()
