// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Globalization;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Fuzz table entries for the windowing, timing, error-handling and flattening operators.</summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>Lists the windowing and timing operators under fuzz; nested windows are flattened back into values.</summary>
    /// <returns>The named operators.</returns>
    private static FuzzOperator[] WindowAndTimeFuzzOperators() =>
    [
        new("buffer time", static (a, _, c) => a.Buffer(FuzzDelay, c).Map(static values => values.Count)),
        new("collect time", static (a, _, c) => a.Collect(FuzzDelay, c).Map(static values => values.Count)),
        new("collect list", static (a, _, _) => a.CollectList().Map(static values => values.Count)),
        new("slice count", static (a, _, _) => a.Slice(FuzzCount).Merge()),
        new("slice count skip", static (a, _, _) => a.Slice(FuzzCount, 1).Merge()),
        new("slice boundary", static (a, b, _) => a.Slice(b).Merge()),
        new("slice closing", static (a, b, _) => a.Slice(() => b.Chain(Signal.Never<int>())).Merge()),
        new("slice opening", static (a, b, _) => a.Slice(b, _ => b).Merge()),
        new("slice time", static (a, _, c) => a.Slice(FuzzDelay, c).Merge()),
        new("slice time count", static (a, _, c) => a.Slice(FuzzDelay, FuzzCount, c).Merge()),
        new("slice time shift", static (a, _, c) => a.Slice(FuzzDelay, FuzzDelay + FuzzDelay, c).Merge()),
        new("window count concat", static (a, _, _) => a.Window(FuzzProbe).Concat()),
        new("calm", static (a, _, c) => a.Calm(FuzzDelay, c)),
        new("emit if quiet", static (a, _, c) => a.EmitIfQuiet(FuzzDelay, c)),
        new("delay start", static (a, _, c) => a.DelayStart(FuzzDelay, c)),
        new("expire", static (a, _, c) => a.Expire(FuzzDelay, c)),
        new("probe", static (a, _, c) => a.Probe(FuzzDelay, c)),
        new("timestamp", static (a, _, c) => a.Timestamp(c).Map(static moment => moment.Value)),
        new("time interval", static (a, _, c) => a.TimeInterval(c).Map(static interval => interval.Value)),
    ];

    /// <summary>Lists the error-handling, flattening and notification operators under fuzz.</summary>
    /// <returns>The named operators.</returns>
    private static FuzzOperator[] FlattenAndRecoverFuzzOperators() =>
    [
        new("recover", static (a, b, _) => a.Recover(_ => b)),
        new("rescue", static (a, b, _) => a.Rescue(_ => b)),
        new("reattempt", static (a, _, _) => a.Reattempt(FuzzCount)),
        new("merge max concurrent", static (a, b, _) => new[] { a, b }.Merge(1)),
        new("merge sources", static (a, b, _) => new[] { a, b }.ToSignal().Merge()),
        new("switch", static (a, b, _) => a.Map(_ => b).Switch()),
        new("bind", static (a, b, _) => a.Bind(_ => b)),
        new("select many result", static (a, b, _) => a.SelectMany(_ => b, static (x, y) => x + y)),
        new("select many enumerable", static (a, _, _) => a.SelectMany(static v => new[] { v, -v })),
        new("spark", static (a, _, _) => a.Spark().Map(static _ => 0)),
        new("materialize round trip", static (a, _, _) => a.Spark().Dematerialize()),
        new("keep not null", static (a, _, _) => a.Map(static v => v > 0 ? Text(v) : null).KeepNotNull().Map(static s => s.Length)),
        new("cast to", static (a, _, _) => a.Map(static v => (object?)v).CastTo<int>()),
        new("do all", static (a, _, _) => a.Do(static _ => { }, static _ => { }, static () => { })),
        new("lead", static (a, _, _) => a.Lead(FuzzFill)),
        new("distinct until changed by", static (a, _, _) => a.DistinctUntilChangedBy(static v => v % FuzzProbe)),
    ];

    /// <summary>Formats a value as invariant text.</summary>
    /// <param name="value">The value to format.</param>
    /// <returns>The text.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string Text(int value) => value.ToString(CultureInfo.InvariantCulture);
}
