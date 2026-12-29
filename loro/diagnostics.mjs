// Static checks only. Never evaluate caller expressions or report option values.
const targets = [{ name: "createLoroText", from: "@absolutejs/sync-loro" }];
function inspectSyncLoro(review, { absent, unknown }) {
  const { call } = review;
  const nonblank = (v) => typeof v === "string" && !!v.trim();
  const arg = (i, key) =>
    call.argumentLiteral ? call.argumentLiteral(i, key) : unknown;
  function check(value, label, predicate) {
    if (value === unknown) review.pending.add(label);
    else if (!predicate(value)) review.errors.add("Supply " + label);
  }
  function replica({ arg, check }) {
    check(arg(0), "a replica name", nonblank);
    if (arg(1) !== absent)
      check(arg(1), "initial text", (v) => typeof v === "string");
  }
  replica({ ...review, arg, check });
}

export default {
  contract: 1,
  check(context) {
    if (!context.reviewSource)
      return [
        {
          id: "source",
          label: "sync-loro diagnostics",
          status: "skip",
          detail: "Use Doctor 0.147.0 or later for package source checks.",
        },
      ];
    return context.reviewSource(targets, inspectSyncLoro);
  },
};
