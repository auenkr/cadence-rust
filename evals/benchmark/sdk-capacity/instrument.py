"""Add measurement-only process accounting and optional pprof to a scratch driver."""
import sys
from pathlib import Path


def instrument(source):
    substitutions = {
        '"os"': '"os"\n"runtime/pprof"\n"syscall"',
        'measuredStartUTC = time.Now().UTC().Format(time.RFC3339Nano)': '''
            var before, after syscall.Rusage
            if err := syscall.Getrusage(syscall.RUSAGE_SELF, &before); err != nil { panic(err) }
            if path := os.Getenv("SDK_CPU_PROFILE"); path != "" {
                profile, err := os.Create(path)
                if err != nil { panic(err) }
                defer profile.Close()
                if err := pprof.StartCPUProfile(profile); err != nil { panic(err) }
            }
            measuredStartUTC = time.Now().UTC().Format(time.RFC3339Nano)''',
        'measuredEndUTC = time.Now().UTC().Format(time.RFC3339Nano)\n\tif *measurementEndFile': '''
            measuredEndUTC = time.Now().UTC().Format(time.RFC3339Nano)
            if err := syscall.Getrusage(syscall.RUSAGE_SELF, &after); err != nil { panic(err) }
            if os.Getenv("SDK_CPU_PROFILE") != "" { pprof.StopCPUProfile() }
            fmt.Printf("measurement_cpu_ns=%d\\n", after.Utime.Nano()+after.Stime.Nano()-before.Utime.Nano()-before.Stime.Nano())
            if *measurementEndFile''',
    }
    for old, new in substitutions.items():
        if source.count(old) != 1:
            raise ValueError(f"expected one match for {old!r}")
        source = source.replace(old, new)
    return source


if __name__ == "__main__":
    path = Path(sys.argv[1])
    path.write_text(instrument(path.read_text()))
