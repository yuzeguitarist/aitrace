import Foundation
import os

func busyCpu(iterations: Int) -> UInt64 {
    var value: UInt64 = 0x9e3779b97f4a7c15
    for index in 0..<iterations {
        value ^= UInt64(index) &* 0x100000001b3
        value = value &+ (value << 13) &+ (value >> 7)
    }
    return value
}

func renderMainThreadFrame(frame: Int) -> UInt64 {
    busyCpu(iterations: 20_000 + frame % 5_000)
}

func performDatabaseLikeWork(page: Int) -> UInt64 {
    busyCpu(iterations: 12_000 + page % 2_000)
}

func decodeMediaBatch(batch: Int) -> UInt64 {
    busyCpu(iterations: 16_000 + batch % 3_000)
}

func runProbe(seconds: TimeInterval) {
    let deadline = Date().addingTimeInterval(seconds)
    let group = DispatchGroup()
    let log = OSLog(subsystem: "dev.aitrace.PerfProbe", category: "probe")

    group.enter()
    DispatchQueue.global(qos: .userInitiated).async {
        var page = 0
        while Date() < deadline {
            _ = performDatabaseLikeWork(page: page)
            if page % 20 == 0 {
                os_log("database page %{public}d", log: log, page)
            }
            page += 1
        }
        group.leave()
    }

    group.enter()
    DispatchQueue.global(qos: .utility).async {
        var batch = 0
        var objects: [Data] = []
        while Date() < deadline {
            _ = decodeMediaBatch(batch: batch)
            objects.append(Data(repeating: UInt8(batch % 251), count: 16_384))
            if objects.count > 64 { objects.removeFirst(32) }
            batch += 1
        }
        group.leave()
    }

    var frame = 0
    var checksum: UInt64 = 0
    while Date() < deadline {
        checksum ^= renderMainThreadFrame(frame: frame)
        frame += 1
    }

    group.wait()
    print("checksum=\(checksum) frames=\(frame)")
}

runProbe(seconds: CommandLine.arguments.dropFirst().first.flatMap(TimeInterval.init) ?? 5)
