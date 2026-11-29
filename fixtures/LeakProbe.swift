import Foundation

@_silgen_name("aitrace_make_malloc_leak")
func aitrace_make_malloc_leak(_ size: Int, _ seed: UInt8)

@_silgen_name("aitrace_scrub_stack")
func aitrace_scrub_stack()

final class AITraceIntentionalLeak {
    var next: AITraceIntentionalLeak?
    var payload: [UInt8]

    init(iteration: Int) {
        payload = [UInt8](repeating: UInt8(iteration & 0xff), count: 2048)
    }
}

@inline(never)
func makeCycleLeak(iteration: Int) {
    let first = AITraceIntentionalLeak(iteration: iteration)
    let second = AITraceIntentionalLeak(iteration: iteration + 1)
    first.next = second
    second.next = first
}

let started = Date()
var iteration = 0
while Date().timeIntervalSince(started) < 11.5 {
    iteration += 1
    aitrace_make_malloc_leak(2048 + (iteration % 4) * 1024, UInt8(iteration & 0xff))
    makeCycleLeak(iteration: iteration)
    aitrace_scrub_stack()
    Thread.sleep(forTimeInterval: 0.25)
}
print("LeakProbe complete iterations=\(iteration)")
