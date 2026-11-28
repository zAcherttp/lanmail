import { Array as Arr, ByteSize, Clock, Effect, FileSystem, Layer, Option, PlatformError, Ref, Stream, String as Str } from "effect"

/**
 * An in-memory FileSystem for unit tests: files and folders in a Ref, modification times from the (test) Clock, and
 * the semantics agent-mail relies on (exclusive create with "wx", rename replacing its target, NotFound / AlreadyExists
 * errors). File events never fire, so watchers run on their poll schedule, which TestClock drives.
 */
interface Node {
  readonly data: Uint8Array
  readonly mtime: number
}

interface State {
  readonly files: ReadonlyMap<string, Node>
  readonly dirs: ReadonlySet<string>
}

/** One key per file: forward slashes, no drive letter (path.resolve adds one on Windows), no trailing slash. */
const normalize = (p: string) => {
  const forward = Str.replace(/^[A-Za-z]:/, "")(Str.replaceAll("\\", "/")(p))
  return forward.length > 1 && Str.endsWith("/")(forward) ? forward.slice(0, -1) : forward
}
const parentOf = (p: string) => {
  const i = p.lastIndexOf("/")
  return i <= 0 ? "/" : p.slice(0, i)
}
const ancestors = (p: string): ReadonlyArray<string> => (p === "/" || parentOf(p) === p ? [p] : [p, ...ancestors(parentOf(p))])
const nameOf = (p: string) => p.slice(p.lastIndexOf("/") + 1)

const error = (tag: "NotFound" | "AlreadyExists" | "BadResource", method: string, path: string) =>
  PlatformError.systemError({ _tag: tag, module: "MemoryFileSystem", method, pathOrDescriptor: path })

const encoder = new TextEncoder()
const decoder = new TextDecoder()

export const layer = Layer.effect(
  FileSystem.FileSystem,
  Effect.gen(function*() {
    const state = yield* Ref.make<State>({ files: new Map(), dirs: new Set(["/"]) })

    const write = (path: string, data: Uint8Array, flag: string | undefined) =>
      Effect.gen(function*() {
        const p = normalize(path)
        const now = yield* Clock.currentTimeMillis
        const created = yield* Ref.modify(state, (s): readonly [boolean, State] =>
          flag === "wx" && (s.files.has(p) || s.dirs.has(p))
            ? [false, s]
            : [true, { ...s, files: new Map([...s.files, [p, { data, mtime: now }]]) }])
        if (!created) return yield* error("AlreadyExists", "writeFile", p)
      })

    const read = (path: string) =>
      Ref.get(state).pipe(
        Effect.flatMap((s) =>
          Option.match(Option.fromNullishOr(s.files.get(normalize(path))), {
            onNone: () => Effect.fail(error("NotFound", "readFile", path)),
            onSome: (n) => Effect.succeed(n.data)
          })
        )
      )

    const info = (type: FileSystem.File.Type, size: number, mtime: number): FileSystem.File.Info => ({
      type,
      mtime: Option.some(new Date(mtime)), // effect-ok: test double builds the Date the real FileSystem would return
      atime: Option.none(),
      birthtime: Option.none(),
      dev: 0n,
      ino: Option.none(),
      mode: 0o644,
      nlink: Option.none(),
      uid: Option.none(),
      gid: Option.none(),
      rdev: Option.none(),
      size: ByteSize.bytes(size),
      blksize: Option.none(),
      blocks: Option.none()
    })

    return FileSystem.makeNoop({
      exists: (path) => Ref.get(state).pipe(Effect.map((s) => s.files.has(normalize(path)) || s.dirs.has(normalize(path)))),
      makeDirectory: (path, options) =>
        Ref.update(state, (s) => ({
          ...s,
          dirs: new Set([...s.dirs, ...(options?.recursive ? ancestors(normalize(path)) : [normalize(path)])])
        })),
      readDirectory: (path) =>
        Ref.get(state).pipe(
          Effect.flatMap((s) => {
            const dir = normalize(path)
            if (!s.dirs.has(dir)) return Effect.fail(error("NotFound", "readDirectory", dir))
            const children = [...s.files.keys(), ...s.dirs].filter((p) => p !== dir && parentOf(p) === dir)
            return Effect.succeed(Arr.dedupe(Arr.map(children, nameOf)))
          })
        ),
      readFile: read,
      readFileString: (path) => Effect.map(read(path), (data) => decoder.decode(data)),
      writeFile: (path, data, options) => write(path, data, options?.flag),
      writeFileString: (path, data, options) => write(path, encoder.encode(data), options?.flag),
      rename: (from, to) =>
        Effect.gen(function*() {
          const a = normalize(from)
          const b = normalize(to)
          const moved = yield* Ref.modify(state, (s): readonly [boolean, State] =>
            Option.match(Option.fromNullishOr(s.files.get(a)), {
              onNone: () => [false, s],
              onSome: (n) => [true, { ...s, files: new Map([...Arr.filter([...s.files], ([k]) => k !== a), [b, n]]) }]
            }))
          if (!moved) return yield* error("NotFound", "rename", a)
        }),
      remove: (path) =>
        Effect.gen(function*() {
          const p = normalize(path)
          const removed = yield* Ref.modify(state, (s): readonly [boolean, State] => {
            const inside = (k: string) => k === p || Str.startsWith(p + "/")(k)
            const found = s.files.has(p) || s.dirs.has(p)
            return [found, {
              files: new Map(Arr.filter([...s.files], ([k]) => !inside(k))),
              dirs: new Set(Arr.filter([...s.dirs], (k) => !inside(k)))
            }]
          })
          if (!removed) return yield* error("NotFound", "remove", p)
        }),
      stat: (path) =>
        Ref.get(state).pipe(
          Effect.flatMap((s) => {
            const p = normalize(path)
            const file = s.files.get(p)
            if (file !== undefined) return Effect.succeed(info("File", file.data.length, file.mtime))
            return s.dirs.has(p) ? Effect.succeed(info("Directory", 0, 0)) : Effect.fail(error("NotFound", "stat", p))
          })
        ),
      watch: () => Stream.never
    })
  })
)
