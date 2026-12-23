//! Linux loopback measurements. Run alone, in release mode, on a quiet host.
use super::*;
use std::io::Read;
use std::time::Instant;

fn counter(path: &str, field: &str) -> u64 {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .find_map(|line| line.trim_start().strip_prefix(field))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

fn cpu_ns(pid: u32) -> u64 {
    std::fs::read_dir(format!("/proc/{pid}/task"))
        .unwrap()
        .map(|task| counter(task.unwrap().path().join("schedstat").to_str().unwrap(), ""))
        .sum()
}

fn p99(mut samples: Vec<u128>) -> u128 {
    samples.sort_unstable();
    samples[samples.len() * 99 / 100]
}

#[tokio::test]
#[ignore = "loopback bandwidth, CPU, RSS and latency"]
async fn compare() {
    let files = Certificates::new();
    let cert = files.0.join("cert");
    let key = files.0.join("key");
    let mut random = vec![0; 4096];
    std::fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut random)
        .unwrap();
    println!(
        "broker,tls,zstd,random,stalled,updates_s,lo_MiB_s,bytes_update,cpu_us_update,rss_KiB_reader,ack99_us,first99_us,all99_us"
    );
    let current = env!("CARGO_BIN_EXE_hermes-broker");
    let mut cases = vec![(current.to_string(), false, false, 4)];
    if let Ok(baseline) = std::env::var("HERMES_BASELINE") {
        cases.insert(0, (baseline, false, false, 4));
    }
    for tls in [false, true] {
        for zstd in [false, true] {
            cases.push((current.to_string(), tls, zstd, 0));
        }
    }
    for (binary, tls, zstd, stalls) in cases {
        for noise in [false, true] {
            let value = if noise { &random[..] } else { &[42; 4096][..] };
            let mut args = vec!["--subscribers", "32", "--io-queue", "2", "--budget", "8192"];
            let mut builder = Client::builder();
            if tls {
                args.extend([
                    "--tls-cert",
                    cert.to_str().unwrap(),
                    "--tls-key",
                    key.to_str().unwrap(),
                ]);
                builder = builder
                    .tls("localhost", &std::fs::read(&cert).unwrap())
                    .unwrap();
            }
            if zstd {
                args.push("--zstd");
                builder = builder.zstd();
            }
            let mut broker = Broker::launch(&binary, &args);
            let pid = broker.0.id();
            let (pub_addr, sub_addr, _) = broker.addresses();
            let client = builder
                .publish_addr(pub_addr)
                .subscribe_addr(sub_addr)
                .build()
                .unwrap();
            let mut writer = client.publisher().await.unwrap();
            let rss = || counter(&format!("/proc/{pid}/smaps_rollup"), "Rss:");
            let bytes = || counter("/proc/net/dev", "lo:");
            let mut readers = Vec::new();
            let mut base = 0;
            for n in 0..16 + stalls {
                let mut stream = client.stream().await.unwrap();
                assert_eq!(
                    stream.next().await.unwrap().unwrap(),
                    Event::Ready { head: 0 }
                );
                readers.push(stream);
                if n == 0 {
                    base = rss();
                }
            }
            let mut ack = Vec::new();
            let mut first = Vec::new();
            let mut all = Vec::new();
            let mut memory = 0.;
            let mut used = 0;
            let mut wire = 0;
            let mut start = Instant::now();
            let samples = 2048;
            for seq in 1..=samples + 32 {
                if seq == 33 {
                    memory = (rss().saturating_sub(base)) as f64 / (readers.len() - 1) as f64;
                    used = cpu_ns(pid);
                    wire = bytes();
                    start = Instant::now();
                }
                let t = Instant::now();
                writer.put(b"k", value).await.unwrap();
                if seq > 32 {
                    ack.push(t.elapsed().as_micros());
                }
                for (i, reader) in readers.iter_mut().take(16).enumerate() {
                    let Some(Ok(Event::Put {
                        seq: n, value: v, ..
                    })) = reader.next().await
                    else {
                        panic!("missed {seq}")
                    };
                    assert_eq!(n, seq);
                    assert_eq!(v, value);
                    if i == 0 && seq > 32 {
                        first.push(t.elapsed().as_micros());
                    }
                }
                if seq > 32 {
                    all.push(t.elapsed().as_micros());
                }
            }
            let time = start.elapsed().as_secs_f64();
            let cpu = (cpu_ns(pid) - used) as f64 / samples as f64 / 1000.;
            let total = (bytes() - wire) as f64;
            let name = if binary == current {
                "current"
            } else {
                "baseline"
            };
            println!(
                "{name},{tls},{zstd},{noise},{stalls},{:.0},{:.1},{:.0},{cpu:.1},{memory:.1},{},{},{}",
                samples as f64 / time,
                total / time / 1048576.,
                total / samples as f64,
                p99(ack),
                p99(first),
                p99(all)
            );
        }
    }
}
