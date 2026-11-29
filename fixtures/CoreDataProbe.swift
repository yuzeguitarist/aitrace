import CoreData
import Foundation

func makeModel() -> NSManagedObjectModel {
    let model = NSManagedObjectModel()
    let entity = NSEntityDescription()
    entity.name = "ProbeItem"
    entity.managedObjectClassName = "NSManagedObject"

    let id = NSAttributeDescription()
    id.name = "id"
    id.attributeType = .integer64AttributeType
    id.isOptional = false

    let name = NSAttributeDescription()
    name.name = "name"
    name.attributeType = .stringAttributeType
    name.isOptional = false

    let payload = NSAttributeDescription()
    payload.name = "payload"
    payload.attributeType = .binaryDataAttributeType
    payload.isOptional = true

    entity.properties = [id, name, payload]
    model.entities = [entity]
    return model
}

let seconds = CommandLine.arguments.dropFirst().first.flatMap(TimeInterval.init) ?? 6.0
let storeURL = URL(fileURLWithPath: "/tmp/CoreDataProbe.sqlite")
try? FileManager.default.removeItem(at: storeURL)
try? FileManager.default.removeItem(atPath: storeURL.path + "-wal")
try? FileManager.default.removeItem(atPath: storeURL.path + "-shm")

let container = NSPersistentContainer(name: "CoreDataProbe", managedObjectModel: makeModel())
let description = NSPersistentStoreDescription(url: storeURL)
description.type = NSSQLiteStoreType
container.persistentStoreDescriptions = [description]
container.loadPersistentStores { _, error in
    if let error { fatalError("store: \(error)") }
}

let context = container.viewContext
let entity = NSEntityDescription.entity(forEntityName: "ProbeItem", in: context)!
let deadline = Date().addingTimeInterval(seconds)
var batch = 0
while Date() < deadline {
    context.reset()
    for i in 0..<150 {
        let object = NSManagedObject(entity: entity, insertInto: context)
        object.setValue(batch * 150 + i, forKey: "id")
        object.setValue("probe-\(batch)-\(i)", forKey: "name")
        object.setValue(Data(repeating: UInt8(i % 251), count: 512), forKey: "payload")
    }
    try? context.save()

    let fetch = NSFetchRequest<NSManagedObject>(entityName: "ProbeItem")
    fetch.predicate = NSPredicate(format: "id >= %d", batch * 100)
    fetch.fetchLimit = 100
    _ = try? context.fetch(fetch)

    if batch % 3 == 2 {
        let all = NSFetchRequest<NSFetchRequestResult>(entityName: "ProbeItem")
        let delete = NSBatchDeleteRequest(fetchRequest: all)
        _ = try? context.execute(delete)
        try? context.save()
    }
    batch += 1
    usleep(40_000)
}
print("done batches=\(batch)")
exit(0)
