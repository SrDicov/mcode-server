import sys, os
raw = sys.argv[1:]
args = []
for a in raw:
    if (
        a.startswith("--target=")
        # zig 0.13 rejects rustc's cortex-a53 erratum flag; dropped until the zig pin supports it.
        or a in ("-Wl,--fix-cortex-a53-843419", "-mfix-cortex-a53-843419")
    ):
        continue
    if a == "-static-pie":
        # zig cc lowers `-static-pie` to `-static -no-pie`, which breaks rcrt1.o
        # (`_DYNAMIC` resolves to 0 and _start_c dereferences it as auxv).
        args += ["-static", "-pie"]
        continue
    args.append(a)
crt = next((a for a in args if os.path.basename(a) in ("crt1.o", "rcrt1.o", "Scrt1.o")), None)
if crt:
    selfdir = os.path.dirname(crt) + "/"
    out = []
    skip = False
    for i, a in enumerate(args):
        if skip:
            skip = False
            continue
        if a == "-lc":
            out.append(selfdir + "libc.a")
            continue
        if a == "-lunwind" or a == "-Wl,-lunwind":
            out.append(selfdir + "libunwind.a")
            continue
        if a == "-l" and i + 1 < len(args) and args[i + 1] == "c":
            out.append(selfdir + "libc.a")
            skip = True
            continue
        if a == "-l" and i + 1 < len(args) and args[i + 1] == "unwind":
            out.append(selfdir + "libunwind.a")
            skip = True
            continue
        out.append(a)
    args = ["-nostdlib"] + [a for a in out if a != "-nostdlib"]
os.execvp("zig", ["zig", "cc", "-target", "aarch64-linux-musl"] + args)
