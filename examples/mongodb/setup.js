// The example database for docs/connectors/mongodb.md.
// Run against a replica set as a user who can create collections and users:
//   mongosh "mongodb://127.0.0.1:27017/?replicaSet=rs0" --file setup.js

const app = db.getSiblingDB("todo");

if (app.getCollectionInfos({ name: "tasks" }).length === 0) {
  app.createCollection("tasks", {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: ["team_id", "title"],
        properties: {
          team_id: { bsonType: "string" },
          title: { bsonType: "string" },
          done: { bsonType: "bool" },
          notes: { bsonType: "string" },
          updated_at: { bsonType: "date" }
        }
      }
    }
  });
  app.tasks.createIndex({ team_id: 1 });
  app.tasks.insertMany([
    { team_id: "red", title: "Buy milk", done: false, notes: "", updated_at: new Date() },
    { team_id: "red", title: "Fix the gate", done: false, notes: "", updated_at: new Date() },
    { team_id: "blue", title: "Not yours", done: false, notes: "", updated_at: new Date() }
  ]);
}

// The user Since connects as. Its privileges come from `since setup`:
//   since setup --config examples/mongodb/since.json --role since > since-setup.js
//   mongosh "$ADMIN_URI" --file since-setup.js
const admin = db.getSiblingDB("admin");
if (admin.getUser("since") === null) {
  admin.createUser({ user: "since", pwd: "since", roles: [] });
}
print("todo database ready");
