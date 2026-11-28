import { describe, expect, it } from "vitest"
import { type PendingMail, type PlanInput, defaultWakeSettings, pairKey, plan } from "../../src/Wake.ts"

const s = defaultWakeSettings
let seq = 0
const mail = (over: Partial<PendingMail> = {}): PendingMail => ({
  id: `m${String(++seq).padStart(4, "0")}`, from: "alice", urgent: false, ack: false, chars: 10, observedAt: 0, ...over
})
const input = (over: Partial<PlanInput>): PlanInput => ({
  now: 100_000, box: "bob", pending: [], lastWakeAt: undefined, pairWakes: new Map(), busy: false, settings: s, ...over
})

describe("defaults match the approved debate table", () => {
  it("has every number", () => {
    expect(s).toEqual({
      quietMs: 3000, burstCapMs: 30000, minGapMs: 15000, pairMax: 4, pairWindowMs: 60000, maxMessages: 10,
      maxChars: 8000, busyExpiryMs: 600000, heartbeatMs: 30000, lockExpiryMs: 90000, unwatchedMs: 600000, stopBlocks: 3
    })
  })
})

describe("rule 1: wait for the burst to finish", () => {
  it("holds while mail is still arriving", () => {
    const now = 100_000
    expect(plan(input({ now, pending: [mail({ observedAt: now - 5000 }), mail({ observedAt: now - 1000 })] }))).toMatchObject({ _tag: "Hold", reason: "burst" })
  })
  it("wakes once with the whole burst after the quiet window", () => {
    const now = 100_000
    const p = plan(input({ now, pending: [mail({ observedAt: now - 5000 }), mail({ observedAt: now - 3000 })] }))
    expect(p).toMatchObject({ _tag: "Wake", more: 0 })
    expect(p._tag === "Wake" && p.ids.length).toBe(2)
  })
  it("never holds past the cap, even if mail keeps coming", () => {
    const now = 100_000
    expect(plan(input({ now, pending: [mail({ observedAt: now - 30_000 }), mail({ observedAt: now - 100 })] }))._tag).toBe("Wake")
    expect(plan(input({ now, pending: [mail({ observedAt: now - 29_000 }), mail({ observedAt: now - 100 })] }))._tag).toBe("Hold")
  })
})

describe("rule 2: never interrupt a busy session", () => {
  it("holds everything, urgent included, while busy", () => {
    expect(plan(input({ busy: true, pending: [mail({ urgent: true })] }))).toMatchObject({ _tag: "Hold", reason: "busy" })
  })
  it("wakes once idle", () => {
    expect(plan(input({ busy: false, pending: [mail()] }))._tag).toBe("Wake")
  })
})

describe("rule 3: the mail goes in the wake, up to a cap", () => {
  it("caps the count and reports the rest", () => {
    const p = plan(input({ pending: Array.from({ length: 13 }, () => mail()) }))
    expect(p).toMatchObject({ _tag: "Wake", more: 3 })
    expect(p._tag === "Wake" && p.ids.length).toBe(10)
  })
  it("caps the characters, oldest first", () => {
    const pending = [mail({ chars: 5000 }), mail({ chars: 2000 }), mail({ chars: 2000 })]
    const p = plan(input({ pending }))
    expect(p._tag === "Wake" && p.ids).toEqual([pending[0]!.id, pending[1]!.id])
    expect(p).toMatchObject({ more: 1, truncated: undefined })
  })
  it("shows the head of a single message over the cap and leaves it unread", () => {
    const pending = [mail({ chars: 9000 }), mail()]
    const p = plan(input({ pending }))
    expect(p).toMatchObject({ _tag: "Wake", ids: [], truncated: pending[0]!.id, more: 1 })
  })
})

describe("rule 4: urgent skips the wait", () => {
  it("skips the burst wait", () => {
    const now = 100_000
    expect(plan(input({ now, pending: [mail({ observedAt: now, urgent: true })] }))).toMatchObject({ _tag: "Wake", urgent: true })
  })
  it("skips the per-box gap", () => {
    const now = 100_000
    expect(plan(input({ now, lastWakeAt: now - 1000, pending: [mail({ urgent: true })] }))._tag).toBe("Wake")
  })
  it("does not skip the pair limit", () => {
    const now = 100_000
    const pairWakes = new Map([[pairKey("bob", "alice"), [now - 1000, now - 2000, now - 3000, now - 4000]]])
    expect(plan(input({ now, pairWakes, pending: [mail({ urgent: true })] }))).toMatchObject({ _tag: "Hold", reason: "pair-limit" })
  })
  it("brings non-urgent mail along", () => {
    const now = 100_000
    const p = plan(input({ now, pending: [mail({ observedAt: now }), mail({ observedAt: now, urgent: true })] }))
    expect(p._tag === "Wake" && p.ids.length).toBe(2)
  })
})

describe("rule 5: no ping-pong", () => {
  it("acks never wake", () => {
    expect(plan(input({ pending: [mail({ ack: true }), mail({ ack: true, urgent: true })] }))).toMatchObject({ _tag: "Hold", reason: "empty" })
  })
  it("acks don't ride along in a wake (they wait for a read)", () => {
    const pending = [mail({ ack: true }), mail()]
    const p = plan(input({ pending }))
    expect(p._tag === "Wake" && p.ids).toEqual([pending[1]!.id])
  })
  it("holds a pair after 4 wakes in 60 s, either direction", () => {
    const now = 100_000
    const pairWakes = new Map([[pairKey("alice", "bob"), [now - 50_000, now - 40_000, now - 30_000, now - 20_000]]])
    expect(plan(input({ now, pairWakes, pending: [mail()] }))).toMatchObject({ _tag: "Hold", reason: "pair-limit" })
  })
  it("frees the pair once old wakes leave the window", () => {
    const now = 100_000
    const pairWakes = new Map([[pairKey("alice", "bob"), [now - 61_000, now - 40_000, now - 30_000, now - 20_000]]])
    expect(plan(input({ now, pairWakes, pending: [mail()] }))._tag).toBe("Wake")
  })
  it("other pairs are not held", () => {
    const now = 100_000
    const pairWakes = new Map([[pairKey("alice", "bob"), [now - 4, now - 3, now - 2, now - 1]]])
    const pending = [mail(), mail({ from: "carol" })]
    const p = plan(input({ now, pairWakes, pending }))
    expect(p._tag === "Wake" && p.ids).toEqual([pending[1]!.id])
  })
})

describe("rule 7: a limit per box", () => {
  it("holds within 15 s of the last wake", () => {
    const now = 100_000
    expect(plan(input({ now, lastWakeAt: now - 14_000, pending: [mail()] }))).toMatchObject({ _tag: "Hold", reason: "gap" })
  })
  it("wakes after the gap with everything held", () => {
    const now = 100_000
    const p = plan(input({ now, lastWakeAt: now - 15_000, pending: [mail(), mail(), mail()] }))
    expect(p._tag === "Wake" && p.ids.length).toBe(3)
  })
})
