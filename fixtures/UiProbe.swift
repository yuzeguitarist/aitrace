import SwiftUI
import Combine
import AppKit

final class AppDelegate: NSObject, NSApplicationDelegate {
    private var window: NSWindow?

    func applicationDidFinishLaunching(_ notification: Notification) {
        let seconds = CommandLine.arguments.dropFirst().first.flatMap(TimeInterval.init) ?? 5.0
        window = NSWindow(
            contentRect: NSRect(x: 120, y: 120, width: 380, height: 260),
            styleMask: [.titled, .closable, .miniaturizable],
            backing: .buffered,
            defer: false
        )
        window?.title = "UiProbe"
        window?.contentView = NSHostingView(rootView: ContentView())
        window?.makeKeyAndOrderFront(nil)
        NSApplication.shared.setActivationPolicy(.regular)
        NSApplication.shared.activate(ignoringOtherApps: true)
        DispatchQueue.main.asyncAfter(deadline: .now() + seconds) {
            NSApplication.shared.terminate(nil)
        }
    }
}

let application = NSApplication.shared
let delegate = AppDelegate()
application.delegate = delegate
application.run()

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
            if tick % 45 == 0 {
                usleep(70_000)
            }
        }
    }
}
