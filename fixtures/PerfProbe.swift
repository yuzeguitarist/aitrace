import Foundation
import os
#if canImport(Metal)
import Metal
#endif
#if canImport(SQLite3)
import SQLite3
#endif

func busyCpu(iterations: Int) -> UInt64 {
    var value: UInt64 = 0x9e3779b97f4a7c15
    for index in 0..<iterations {
        value ^= UInt64(index) &* 0x100000001b3
        value = value &+ (value << 13) &+ (value >> 7)
    }
    return value
}

func renderMainThreadFrame(frame: Int) -> UInt64 {
    busyCpu(iterations: 18_000 + frame % 4_000)
}

func performDatabaseLikeWork(page: Int) -> UInt64 {
    busyCpu(iterations: 10_000 + page % 2_000)
}

func decodeMediaBatch(batch: Int) -> UInt64 {
    busyCpu(iterations: 14_000 + batch % 3_000)
}

func performFileIO(iteration: Int, log: OSLog) {
    let path = URL(fileURLWithPath: NSTemporaryDirectory()).appendingPathComponent("aitrace-probe-io.bin")
    let payload = Data(repeating: UInt8(iteration % 251), count: 64 * 1024)
    try? payload.write(to: path, options: .atomic)
    _ = try? Data(contentsOf: path)
    if iteration % 12 == 0 {
        try? FileManager.default.removeItem(at: path)
        os_log("file io iteration %{public}d", log: log, iteration)
    }
}

func performNetworkIteration(iteration: Int, log: OSLog) {
    guard let url = URL(string: "http://127.0.0.1:49322/aitrace-probe?i=\(iteration)") else { return }
    let semaphore = DispatchSemaphore(value: 0)
    let config = URLSessionConfiguration.ephemeral
    config.timeoutIntervalForRequest = 0.35
    config.timeoutIntervalForResource = 0.5
    let session = URLSession(configuration: config)
    session.dataTask(with: url) { _, _, _ in
        semaphore.signal()
    }.resume()
    _ = semaphore.wait(timeout: .now() + 0.6)
    session.invalidateAndCancel()
    if iteration % 8 == 0 {
        os_log("network iteration %{public}d", log: log, iteration)
    }
}

func performSQLiteWork(iteration: Int) {
    #if canImport(SQLite3)
    var db: OpaquePointer?
    let path = NSTemporaryDirectory() + "aitrace-probe.sqlite"
    guard sqlite3_open(path, &db) == SQLITE_OK else { return }
    defer { sqlite3_close(db) }
    sqlite3_exec(db, "create table if not exists probe(id integer primary key, value text)", nil, nil, nil)
    let sql = "insert into probe(value) values('value-\(iteration)')"
    sqlite3_exec(db, sql, nil, nil, nil)
    if iteration % 10 == 0 {
        sqlite3_exec(db, "delete from probe where id < (select max(id) from probe) - 100", nil, nil, nil)
    }
    #endif
}

func performLeak(iteration: Int) {
    if iteration % 5 == 0 {
        let size = 2048 + (iteration % 4) * 1024
        if let leaked = malloc(size) {
            leaked.storeBytes(of: UInt8(iteration & 0xff), as: UInt8.self)
        }
    }
}

func performMetalWork() {
    #if canImport(Metal)
    guard let device = MTLCreateSystemDefaultDevice(),
          let queue = device.makeCommandQueue(),
          let source = device.makeBuffer(length: 64 * 1024, options: .storageModeShared),
          let dest = device.makeBuffer(length: 64 * 1024, options: .storageModeShared),
          let command = queue.makeCommandBuffer(),
          let blit = command.makeBlitCommandEncoder()
    else { return }
    blit.copy(from: source, sourceOffset: 0, to: dest, destinationOffset: 0, size: 64 * 1024)
    blit.endEncoding()
    command.commit()
    command.waitUntilCompleted()
    #endif
}

func runProbe(seconds: TimeInterval) {
    let deadline = Date().addingTimeInterval(seconds)
    let group = DispatchGroup()
    let log = OSLog(subsystem: "dev.aitrace.PerfProbe", category: "probe")
    let signposter = OSSignposter(subsystem: "dev.aitrace.PerfProbe", category: .pointsOfInterest)
    let taskDone = DispatchSemaphore(value: 0)

    Task.detached(priority: .userInitiated) {
        var iteration = 0
        while Date() < deadline {
            let signpost = signposter.beginInterval("sqlite-work")
            performSQLiteWork(iteration: iteration)
            signposter.endInterval("sqlite-work", signpost)
            try? await Task.sleep(nanoseconds: 1_000_000)
            iteration += 1
        }
        taskDone.signal()
    }

    group.enter()
    DispatchQueue.global(qos: .userInitiated).async {
        var page = 0
        while Date() < deadline {
            _ = performDatabaseLikeWork(page: page)
            performFileIO(iteration: page, log: log)
            if page % 3 == 0 { performNetworkIteration(iteration: page, log: log) }
            performLeak(iteration: page)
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
            objects.append(Data(repeating: UInt8(batch % 251), count: 32_768))
            if objects.count > 96 { objects.removeFirst(48) }
            if batch % 7 == 0 { performMetalWork() }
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
    _ = taskDone.wait(timeout: .now() + 1)
    print("checksum=\(checksum) frames=\(frame)")
}

runProbe(seconds: CommandLine.arguments.dropFirst().first.flatMap(TimeInterval.init) ?? 5)
