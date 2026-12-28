import { useEffect, useState } from "react";

type Frame = [reading: number, merging: number, files: number[]]; // negative size: merged before
interface Setting {
  trace: string; mb: number; delay: number; tuned: string; tables: number; writes: number; queries: number;
  reading: number[]; merging: number[]; merges: number[];
  saved: number; saved_range: [number, number]; cheaper_in: number; clusters: number[][];
  by_use: { use: string; tables: number; tuned: [number, number]; rent: [number, number] }[];
}
interface Study {
  rules: string[];
  settings: Setting[];
  near_best: { windows: number; writes: number; total: number[]; worst: number[] };
  shifts: ({ name: string; never: number; rent: number } & Record<string, number | string>)[];
  stories: { kind: string; of: number; reads: number[]; rules: Record<string, { frames: Frame[]; merges: number }> }[];
  measured: {
    delays: { delay: number; open: number; fixed: number; per_mb: number; reads: [number, number][] }[];
    rehearsal: { rule: string; queries: number; seconds: number; opening_by_model: number; merges: number; merges_by_model: number }[];
  };
}
const pct = (v: number) => `${Math.round(v * 100)}%`;
const big = (v: number) => Math.round(v).toLocaleString("en-IN");
const ruleName = (r: string) =>
  r === "rent" ? "Compactor" : r === "never" ? "Never merge" : r.endsWith("files") ? `Every ${r}` : r === "1 hours" ? "Every hour" : `Every ${r}`;

export function App() {
  const [study, setStudy] = useState<Study | null>(null);
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    fetch(`${import.meta.env.BASE_URL}study.json`)
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error(String(r.status)))))
      .then(setStudy, () => setFailed(true));
  }, []);
  if (failed) return <p className="pad" role="alert">No results yet. Run: compactor study</p>;
  if (!study) return <p className="pad">Loading…</p>;
  return (
    <>
      <Player study={study} />
      <main>
        <Bill study={study} />
        <Risk study={study} />
        <Real study={study} />
        <section>
          <h2>Use it on an Iceberg table</h2>
          <p>Give it the table and a list of when queries ran. It keeps no state of its own: what it needs is in the table's snapshots, so it can run from any scheduler.</p>
          <pre tabIndex={0}>compactor tend ./lake shop.orders queries.csv</pre>
        </section>
      </main>
    </>
  );
}

function Player({ study }: { study: Study }) {
  const [which, setWhich] = useState(2);
  const [at, setAt] = useState(70);
  const [playing, setPlaying] = useState(false);
  const story = study.stories[which]!;
  const last = story.reads.length - 1;
  useEffect(() => {
    if (!playing) return;
    const t = setInterval(() => setAt((a) => {
      if (a >= last) { setPlaying(false); return a; }
      return a + 1;
    }), 140);
    return () => clearInterval(t);
  }, [playing, last]);
  const queries = story.reads.slice(0, at + 1).reduce((a, b) => a + b, 0);
  return (
    <header>
      <p className="brand">Compactor</p>
      <h1>Merge small files once the queries have paid for it</h1>
      <p className="lead">
        Every write to a data lake adds a file, and every query pays to open each one. Merging them costs too. Tools merge by a fixed rule, even
        if nobody reads the table. This one adds up what queries lose, and merges when that reaches the price.
      </p>
      <div className="controls">
        <fieldset>
          <legend>Real table from Amazon's query log</legend>
          {study.stories.map((s, i) => (
            <button key={s.kind} type="button" aria-pressed={i === which} onClick={() => { setWhich(i); setAt(0); setPlaying(true); }}>{s.kind}</button>
          ))}
        </fieldset>
        <div className="time">
          <button type="button" onClick={() => { if (at >= last) setAt(0); setPlaying(!playing); }}>{playing ? "Pause" : "Play"}</button>
          <label htmlFor="at">Write {at + 1}, {queries.toLocaleString("en-IN")} queries</label>
          <input id="at" type="range" min={0} max={last} value={at} onChange={(e) => { setPlaying(false); setAt(Number(e.target.value)); }} />
        </div>
      </div>
      <div className="panes">
        {Object.entries(story.rules).map(([rule, r]) => {
          const [reading, merging, files] = r.frames[at]!;
          return (
            <div key={rule} className="pane">
              <h2>{ruleName(rule)}</h2>
              <p className="cost"><b>{(reading + merging).toFixed(1)} s</b> spent: {reading.toFixed(1)} opening files, {merging.toFixed(1)} merging</p>
              <div className="files" role="img" aria-label={`${files.length} small files`}>
                {files.map((f, i) => <i key={i} className={f < 0 ? "merged" : ""} style={{ height: `${14 + 80 * Math.sqrt(Math.min(96, Math.abs(f)) / 96)}px` }} />)}
              </div>
              <p>{files.length} small {files.length === 1 ? "file" : "files"}</p>
            </div>
          );
        })}
      </div>
      <p className="key"><i /> as written <i className="merged" /> merged before. Taller is bigger. Files near the target size of 128 MB are left out. Each is the middle table of its kind, by queries per write.</p>
    </header>
  );
}

function Bill({ study }: { study: Study }) {
  const [at, setAt] = useState(0);
  const s = study.settings[at]!;
  const tuned = study.rules.indexOf(s.tuned);
  const show = study.rules.map((_, i) => i).filter((i) => study.rules[i] !== "never").sort((a, b) => s.reading[a]! + s.merging[a]! - s.reading[b]! - s.merging[b]!);
  const top = Math.max(...show.map((i) => s.reading[i]! + s.merging[i]!));
  const names = ["2 MB writes", "0.2 MB writes", "20 MB writes", "faster storage", "the clusters I built it on"];
  return (
    <section>
      <h2>{pct(s.saved)} less compute than the best fixed rule</h2>
      <p>
        {big(s.writes)} writes and {big(s.queries)} queries on {big(s.tables)} tables, from {s.clusters.length} clusters. The fixed rule was tuned on the first 30 days and both were scored on
        the next 60. The log does not say how big each write was, so I assumed sizes and tried several. With 95% confidence the saving is between {pct(s.saved_range[0])} and {pct(s.saved_range[1])}
        {s.saved_range[0] < 0 ? ", so here it may be nothing" : ""}. It was cheaper in {s.cheaper_in} of {s.clusters.length} clusters.
      </p>
      <fieldset>
        <legend>Assume</legend>
        {names.map((n, i) => <button key={n} type="button" aria-pressed={i === at} onClick={() => setAt(i)}>{n}</button>)}
      </fieldset>
      <div className="bars">
        {show.map((i) => (
          <div key={i} className={study.rules[i] === "rent" ? "us" : ""}>
            <span>{ruleName(study.rules[i]!)}{i === tuned ? " (tuned)" : ""}</span>
            <div className="track">
              <i className="open" style={{ width: `${(s.reading[i]! / top) * 100}%` }} />
              <i className="merge" style={{ width: `${(s.merging[i]! / top) * 100}%` }} />
            </div>
            <b>{big((s.reading[i]! + s.merging[i]!) / 3600)} h</b>
          </div>
        ))}
      </div>
      <p className="key"><i className="open" /> queries opening small files <i className="merge" /> merging. Never merging would cost {big((s.reading[0]! + s.merging[0]!) / 3600)} hours.</p>
      <h3>Where the saving comes from</h3>
      <div className="scroll" tabIndex={0}>
        <table>
          <thead><tr><th>Queries per write</th><th>Tables</th><th>{ruleName(s.tuned)}</th><th>Compactor</th></tr></thead>
          <tbody>{s.by_use.map((u) => (
            <tr key={u.use}><td>{u.use}</td><td>{big(u.tables)}</td><td>{((u.tuned[0] + u.tuned[1]) / 3600).toFixed(1)} h</td><td><b>{((u.rent[0] + u.rent[1]) / 3600).toFixed(1)} h</b></td></tr>
          ))}</tbody>
        </table>
      </div>
    </section>
  );
}

function Risk({ study }: { study: Study }) {
  const n = study.near_best;
  const rent = study.rules.indexOf("rent");
  const tuned = study.settings[0]!.tuned;
  const t = study.rules.indexOf(tuned);
  return (
    <section>
      <h2>At worst, {n.worst[rent]!.toFixed(1)} times the best possible</h2>
      <p>
        For short stretches the cheapest schedule can be computed afterwards, knowing everything. Over {big(n.windows)} real stretches of {n.writes} writes, this rule cost{" "}
        {n.total[rent]!.toFixed(2)} times that on average. {ruleName(tuned)} cost {n.total[t]!.toFixed(2)} times, and {big(n.worst[t]!)} times at worst, on a table that was barely read.
      </p>
      <div className="scroll" tabIndex={0}>
        <table>
          <thead><tr><th>When the workload changes</th><th>Never merge</th><th>{ruleName(tuned)}</th><th>Compactor</th></tr></thead>
          <tbody>{study.shifts.map((s) => (
            <tr key={s.name}><td>{s.name[0]!.toUpperCase() + s.name.slice(1)}</td><td>{s.never.toFixed(1)}×</td><td>{Number(s[tuned]).toFixed(1)}×</td><td><b>{s.rent.toFixed(1)}×</b></td></tr>
          ))}</tbody>
        </table>
      </div>
      <p className="soft">Cost compared with the best schedule in hindsight. In the last row, queries stop each time right after the rule has merged. These five are invented.</p>
    </section>
  );
}

function Real({ study }: { study: Study }) {
  const slow = study.measured.delays.at(-1)!;
  const [never, ...rest] = study.measured.rehearsal;
  return (
    <section>
      <h2>The prices are measured on real tables</h2>
      <p>
        I built real Iceberg tables behind a file server that waits {slow.delay} s before each answer, like cloud storage. One more file adds {(slow.open * 1000).toFixed(1)} ms to a query. A merge takes{" "}
        {slow.fixed.toFixed(1)} s plus {(slow.per_mb * 1000).toFixed(0)} ms for each MB. Then I played one workload of {never!.queries} queries on real tables, to see if the model holds.
      </p>
      <div className="scroll" tabIndex={0}>
        <table>
          <thead><tr><th>Rule</th><th>Query time saved, predicted</th><th>Query time saved, measured</th><th>Merges, predicted</th><th>Merges, measured</th></tr></thead>
          <tbody>{rest.map((r) => (
            <tr key={r.rule}>
              <td>{ruleName(r.rule)}</td><td>{(never!.opening_by_model - r.opening_by_model).toFixed(1)} s</td><td>{(never!.seconds - r.seconds).toFixed(1)} s</td>
              <td>{r.merges_by_model}</td><td>{r.merges}</td>
            </tr>
          ))}</tbody>
        </table>
      </div>
    </section>
  );
}
