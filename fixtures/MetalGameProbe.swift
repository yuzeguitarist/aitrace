import AppKit
import MetalKit

final class Renderer: NSObject, MTKViewDelegate {
    let device: MTLDevice
    let queue: MTLCommandQueue
    let pipeline: MTLRenderPipelineState
    var frame = 0

    init?(view: MTKView) {
        guard let device = view.device, let queue = device.makeCommandQueue() else { return nil }
        self.device = device
        self.queue = queue
        let source = """
        #include <metal_stdlib>
        using namespace metal;
        vertex float4 probeVertex(uint id [[vertex_id]]) {
            float2 pos[3] = {float2(-0.8, -0.8), float2(0.8, -0.8), float2(0.0, 0.8)};
            float scale = 0.2 + float(id % 13) * 0.015;
            float angle = float(id % 64) * 0.1;
            float2 p = pos[id % 3] * scale + float2(cos(angle), sin(angle)) * 0.35;
            return float4(p, 0.0, 1.0);
        }
        fragment float4 probeFragment(float4 p [[position]]) {
            float wave = sin(p.x * 0.11) * cos(p.y * 0.13);
            return float4(0.2 + wave * 0.3, 0.35, 0.8 - wave * 0.2, 1.0);
        }
        """
        do {
            let library = try device.makeLibrary(source: source, options: nil)
            let descriptor = MTLRenderPipelineDescriptor()
            descriptor.vertexFunction = library.makeFunction(name: "probeVertex")
            descriptor.fragmentFunction = library.makeFunction(name: "probeFragment")
            descriptor.colorAttachments[0].pixelFormat = view.colorPixelFormat
            pipeline = try device.makeRenderPipelineState(descriptor: descriptor)
        } catch {
            fputs("metal pipeline failed: \(error)\n", stderr)
            return nil
        }
        super.init()
    }

    func mtkView(_ view: MTKView, drawableSizeWillChange size: CGSize) {}

    func draw(in view: MTKView) {
        frame += 1
        guard let drawable = view.currentDrawable,
              let pass = view.currentRenderPassDescriptor,
              let command = queue.makeCommandBuffer(),
              let encoder = command.makeRenderCommandEncoder(descriptor: pass) else { return }
        pass.colorAttachments[0].clearColor = MTLClearColorMake(0.02, 0.02, 0.04, 1.0)
        encoder.setRenderPipelineState(pipeline)
        encoder.drawPrimitives(type: .triangle, vertexStart: 0, vertexCount: 3 * 192)
        encoder.endEncoding()
        command.present(drawable)
        command.commit()
    }
}

let app = NSApplication.shared
app.setActivationPolicy(.regular)
let frame = NSRect(x: 120, y: 120, width: 720, height: 480)
let window = NSWindow(contentRect: frame, styleMask: [.titled, .closable], backing: .buffered, defer: false)
window.title = "MetalGameProbe"
guard let device = MTLCreateSystemDefaultDevice() else {
    fputs("metal unavailable\n", stderr)
    exit(2)
}
let view = MTKView(frame: window.contentView?.bounds ?? frame, device: device)
view.preferredFramesPerSecond = 120
view.enableSetNeedsDisplay = false
view.isPaused = false
window.contentView = view
window.makeKeyAndOrderFront(nil)
app.activate(ignoringOtherApps: true)
guard let renderer = Renderer(view: view) else { exit(3) }
view.delegate = renderer
let deadline = Date().addingTimeInterval(5.0)
while Date() < deadline {
    if let event = app.nextEvent(matching: .any, until: Date().addingTimeInterval(0.01), inMode: .default, dequeue: true) {
        app.sendEvent(event)
    }
    RunLoop.current.run(until: Date().addingTimeInterval(0.01))
}
print("frames \(renderer.frame)")
