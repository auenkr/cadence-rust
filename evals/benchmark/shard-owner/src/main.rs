mod bench;
mod codec;
mod depth;
mod direct;
mod faults;
mod journal;
mod owner;

use std::path::Path;

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let [_, mode, fixtures, directory, rest @ ..] = args.as_slice() else {
        panic!(
            "usage: shard-owner-eval <faults|short-faults|direct-faults|joined-faults|bench|depth|short-depth|direct-depth|joined-depth|crash> <fixtures> <work> [mode arguments]"
        );
    };
    let fixtures = Path::new(fixtures);
    let directory = Path::new(directory);
    let sources = codec::load(fixtures).unwrap();
    let local = codec::steps(&sources[0]).unwrap();
    let matching = codec::steps(&sources[1]).unwrap();
    let echoes = [local.as_slice(), matching.as_slice()];
    assert_eq!(echoes.map(<[_]>::len), [6, 7]);
    for echo in echoes {
        assert!(
            echo.windows(2)
                .all(|pair| pair[0].source_epoch <= pair[1].source_epoch)
        );
    }
    match (mode.as_str(), rest) {
        ("faults", []) => faults::run(directory, fixtures, echoes),
        ("short-faults", []) => faults::short(directory, fixtures, echoes),
        ("direct-faults", []) => faults::direct(directory, fixtures, echoes),
        ("joined-faults", []) => faults::joined(directory, fixtures, echoes),
        ("bench", [cpus]) => bench::run(directory, echoes, cpus),
        ("depth", [cpus, shards, devices @ ..]) => {
            depth::run(
                directory,
                echoes,
                cpus,
                shards.parse().unwrap(),
                devices,
                journal::Layout::Padded,
                false,
            );
        }
        ("short-depth", [cpus, devices @ ..]) => {
            depth::run(
                directory,
                echoes,
                cpus,
                32,
                devices,
                journal::Layout::Short,
                false,
            );
        }
        ("direct-depth" | "joined-depth", [cpus, devices @ ..]) => {
            depth::run(
                directory,
                echoes,
                cpus,
                32,
                devices,
                journal::Layout::Direct,
                mode == "joined-depth",
            );
        }
        ("crash", [mode, point]) => faults::child(directory, &sources[1], mode, point),
        _ => panic!("unknown mode or arguments"),
    }
}
