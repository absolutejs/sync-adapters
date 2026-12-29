// Static checks only. Never evaluate caller expressions or report option values.
const targets = [
  {
    name: "createNativeSyncBroker",
    from: "@absolutejs/sync-capacitor/server",
    fields: {
      origin: "string",
      authenticate: "function",
      issue: "function",
      consume: "function",
      authorize: "function",
      dispatch: "function",
    },
  },
  {
    name: "configureCapacitorBackgroundSync",
    from: "@absolutejs/sync-capacitor",
    fields: {
      endpoint: "string",
      issuer: "string",
      clientId: "string",
      namespace: "string",
      databaseName: "string",
      intervalMinutes: "number",
      maxMutations: "number",
      maxPulls: "number",
      maxAttempts: "number",
    },
  },
  {
    name: "createCapacitorSyncLocalStore",
    from: "@absolutejs/sync-capacitor",
    fields: { databaseName: "string", connection: "function", now: "function" },
  },
];
function inspectSyncCapacitor(review, { absent, unknown }) {
  const { call, errors, pending } = review;
  const target = targets.find(
    (entry) => entry.name === call.name && entry.from === call.from,
  );
  for (const [key, kind] of Object.entries(target.fields)) {
    const field = call.argumentField?.(0, key);
    if (!field || field.literal === absent) {
      continue;
    }
    const { literal: value, callback } = field;
    if (value === unknown && callback === unknown) {
      pending.add(key);
      continue;
    }
    const valid = Array.isArray(kind)
      ? kind.includes(value)
      : kind === "function"
        ? callback === true
        : typeof value === kind;
    if (!valid) {
      errors.add(
        "Set " +
          key +
          " to " +
          (Array.isArray(kind) ? "one of " + kind.join(", ") : "a " + kind),
      );
      continue;
    }
    if (
      ["origin", "clientId", "issuer"].includes(key) &&
      !(value.trim().length > 0)
    )
      errors.add("Use nonblank text for " + key);
  }
}
export default {
  contract: 1,
  check(context) {
    if (!context.reviewSource)
      return [
        {
          id: "source",
          label: "sync-capacitor diagnostics",
          status: "skip",
          detail: "Use Doctor 0.147.0 or later for package source checks.",
        },
      ];
    return context.reviewSource(targets, inspectSyncCapacitor);
  },
};
