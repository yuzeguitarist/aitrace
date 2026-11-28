import SwiftUI
import Combine
import AppKit

@main
struct UiProbeApp: App {
    init() {
        let seconds = CommandLine.arguments.dropFirst().first.flatMap(TimeInterval.init) ?? 5.0
        DispatchQueue.main.asyncAfter(deadline: .now() + seconds) {
            NSApplication.shared.terminate(nil)
        }
    }

    var body: some Scene {
        WindowGroup("UiProbe") {
            ContentView()
                .frame(width: 360, height: 240)
        }
    }
}

struct ContentView: View {
    @State private var tick = 0
    private let timer = Timer.publish(every: 1.0 / 30.0, on: .main, in: .common).autoconnect()

    var body: some View {
        VStack(spacing: 18) {
            Circle()
                .fill(Color(hue: Double(tick % 240) / 240.0, saturation: 0.8, brightness: 0.9))
                .frame(width: 80 + CGFloat(tick % 20), height: 80 + CGFloat(tick % 20))
                .animation(.easeInOut(duration: 0.12), value: tick)
            Text("UiProbe tick \(tick)")
                .font(.title2)
        }
        .padding()
        .onReceive(timer) { _ in
            tick += 1
            if tick % 12 == 0 {
                var value: UInt64 = 0
                for i in 0..<100_000 {
                    value = value &+ UInt64(i & 0xff) &+ (value >> 3)
                }
                tick += Int(value & 1)
            }
        }
    }
}
