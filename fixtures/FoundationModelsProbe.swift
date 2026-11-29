import Foundation
import FoundationModels

let seconds = CommandLine.arguments.dropFirst().first.flatMap(TimeInterval.init) ?? 3.0
let semaphore = DispatchSemaphore(value: 0)

Task {
    defer { semaphore.signal() }
    let model = SystemLanguageModel.default
    guard case .available = model.availability else {
        print("foundation model unavailable: \(model.availability)")
        return
    }
    let session = LanguageModelSession(instructions: "Answer with one short sentence.")
    let deadline = Date().addingTimeInterval(seconds)
    var count = 0
    while Date() < deadline {
        if let response = try? await session.respond(to: "Say probe \(count).") {
            count += response.content.count
        }
    }
    print("responses=\(count)")
}

_ = semaphore.wait(timeout: .now() + seconds + 10)
