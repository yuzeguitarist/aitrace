import AVFoundation
import Foundation

let seconds = CommandLine.arguments.dropFirst().first.flatMap(TimeInterval.init) ?? 5.0
let engine = AVAudioEngine()
let player = AVAudioPlayerNode()
guard let format = AVAudioFormat(standardFormatWithSampleRate: 44_100, channels: 2) else { exit(1) }
let sampleRate = format.sampleRate
let frameCount = AVAudioFrameCount(format.channelCount * 512)

if let buffer = AVAudioPCMBuffer(pcmFormat: format, frameCapacity: frameCount) {
    buffer.frameLength = frameCount
    for channel in 0..<Int(format.channelCount) {
        let data = buffer.floatChannelData![channel]
        for frame in 0..<Int(frameCount) {
            data[frame] = sin(2.0 * Float.pi * 440.0 * Float(frame) / Float(sampleRate)) * 0.1
        }
    }
    engine.attach(player)
    engine.connect(player, to: engine.mainMixerNode, format: format)
    try? engine.start()
    player.scheduleBuffer(buffer, at: nil, options: [.loops])
    player.play()
    Thread.sleep(forTimeInterval: seconds)
    player.stop()
    engine.stop()
}
