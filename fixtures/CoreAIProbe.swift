import CoreML
import Foundation

let args = Array(CommandLine.arguments.dropFirst())
let seconds = args.first.flatMap(TimeInterval.init) ?? 3.0
let modelPath = args.dropFirst().first ?? "/System/Library/CoreServices/MapsSuggestionsTransportModePrediction.mlmodelc"
let url = URL(fileURLWithPath: modelPath)

let configuration = MLModelConfiguration()
if args.dropFirst(2).first == "ane" {
    configuration.computeUnits = .cpuAndNeuralEngine
} else if args.dropFirst(2).first == "gpu" {
    configuration.computeUnits = .cpuAndGPU
} else {
    configuration.computeUnits = .all
}
guard let model = try? MLModel(contentsOf: url, configuration: configuration) else {
    print("model unavailable: \(modelPath)")
    exit(2)
}

var values: [String: MLFeatureValue] = [:]
for (index, name) in model.modelDescription.inputDescriptionsByName.keys.sorted().enumerated() {
    let desc = model.modelDescription.inputDescriptionsByName[name]
    if desc?.type == .multiArray, let shape = desc?.multiArrayConstraint?.shape {
        if let array = try? MLMultiArray(shape: shape, dataType: .float32) {
            for offset in 0..<array.count {
                array[offset] = NSNumber(value: Float((offset + index) % 11) / 10.0)
            }
            values[name] = MLFeatureValue(multiArray: array)
        }
    } else if desc?.type == .double {
        values[name] = MLFeatureValue(double: Double((index % 7) + 1) / 3.0)
    } else if desc?.type == .int64 {
        values[name] = MLFeatureValue(int64: Int64(index + 1))
    } else if desc?.type == .string {
        values[name] = MLFeatureValue(string: "probe")
    }
}
guard let provider = try? MLDictionaryFeatureProvider(dictionary: values) else {
    print("feature provider unavailable")
    exit(2)
}

let deadline = Date().addingTimeInterval(seconds)
var count = 0
while Date() < deadline {
    autoreleasepool {
        _ = try? model.prediction(from: provider)
    }
    count += 1
    if count % 100 == 0 { usleep(2_000) }
}
print("predictions=\(count)")
