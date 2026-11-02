// Initialize the single-node replica set and seed the test schema.
// Idempotent: safe to run on every `docker compose up`.

try {
  rs.status();
} catch (e) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: (typeof process !== "undefined" && process.env.MONGO_HOST) || "mongo:27017" }] });
  while (!db.hello().isWritablePrimary) sleep(200);
}

const app = db.getSiblingDB("app");

// Collections mirror the Postgres test schema. Scope fields are top-level.
// employees carries a $jsonSchema validator; training_records does not, so
// check-config can warn that nothing validates writes to it.
if (!app.getCollectionNames().includes("employees")) {
  app.createCollection("employees", {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: ["tenant_id", "site_id"],
        properties: {
          tenant_id: { bsonType: "int" },
          site_id: { bsonType: "int" },
          first_name: { bsonType: "string" },
          last_name: { bsonType: "string" },
          title: { bsonType: "string" },
          notes: { bsonType: "string" },
          password_hash: { bsonType: "string" },
          pay_rate: { bsonType: "decimal" },
          hired_on: { bsonType: "date" },
          active: { bsonType: "bool" }
        }
      }
    }
  });
  app.employees.createIndex({ tenant_id: 1, site_id: 1 });
}
if (!app.getCollectionNames().includes("training_records")) {
  app.createCollection("training_records");
  // No index on employee_id on purpose, to exercise the warning.
}
if (!app.getCollectionNames().includes("shift_types")) {
  app.createCollection("shift_types");
}

// Roles used by the tests: read-only, and read-write with change streams.
const admin = db.getSiblingDB("admin");
const users = admin.getUsers().users.map(u => u.user);
if (!users.includes("since_ro")) {
  admin.createUser({ user: "since_ro", pwd: "x", roles: [{ role: "read", db: "app" }] });
}
if (!users.includes("since_rw")) {
  admin.createUser({ user: "since_rw", pwd: "x", roles: [{ role: "readWrite", db: "app" }] });
}
print("mongo ready");
