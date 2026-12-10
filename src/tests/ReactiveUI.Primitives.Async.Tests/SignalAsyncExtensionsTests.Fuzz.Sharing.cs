// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Async fuzz table entries for sharing, grouping, flattening, timing and the parity helpers.</summary>
public sealed partial class SignalAsyncExtensionsTests
{
    /// <summary>
    /// A delay far longer than any test, so time-based operators subscribe, receive and tear down their timers
    /// without a timer ever firing, which keeps the property deterministic.
    /// </summary>
    private static readonly TimeSpan FuzzLongDelay = TimeSpan.FromHours(1);

    /// <summary>Lists the sharing, grouping and flattening operators under fuzz.</summary>
    /// <returns>The named operators.</returns>
    private static AsyncFuzzOperator[] SharingAsyncFuzzOperators() =>
    [
        new("publish ref count", static (a, _) => a.Publish().RefCount()),
        new("stateless publish ref count", static (a, _) => a.StatelessPublish().RefCount()),
        new("replay latest publish ref count", static (a, _) => a.ReplayLatestPublish().RefCount()),
        new("publish with initial ref count", static (a, _) => a.Publish(FuzzFill).RefCount()),
        new("group by", static (a, _) => a.GroupBy(static v => v % FuzzCount).FlatMap(static group => group)),
        new("partition true", static (a, _) => a.Partition(static v => v > 0).True),
        new("partition false", static (a, _) => a.Partition(static v => v > 0).False),
        new("merge source of sources", static (a, b) => a.Map(_ => b).Merge()),
        new("merge max concurrent", static (a, _) => a.Map(SignalAsync.Return).Merge(1)),
        new("concat source of sources", static (a, b) => a.Map(_ => b).Concat()),
        new("sync latest list", static (a, b) => new[] { a, b }.SyncLatest(static values => values.Count)),
        new("distinct until changed by", static (a, _) => a.DistinctUntilChangedBy(static v => v % FuzzProbe)),
        new("for each", static (a, _) => a.Map(static v => (IEnumerable<int>)new[] { v, -v }).ForEach<int>()),
        new("drop if busy", static (a, _) => a.DropIfBusy(static (_, _) => default)),
        new("latest or default", static (a, _) => a.LatestOrDefault(FuzzFill)),
        new("log errors", static (a, _) => a.LogErrors(static _ => { })),
        new("wait until", static (a, _) => a.WaitUntil(static v => v > 0)),
        new("replay last on subscribe", static (a, _) => a.ReplayLastOnSubscribe(FuzzFill)),
        new("catch ignore", static (a, _) => a.CatchIgnore()),
        new("catch and return", static (a, _) => a.CatchAndReturn(FuzzFill)),
        new("do on subscribe", static (a, _) => a.DoOnSubscribe(static () => { })),
        new("scan with initial", static (a, _) => a.ScanWithInitial(FuzzFill, static (acc, v) => acc + v)),
        new("get min", static (a, b) => a.GetMin(b)),
        new("get max", static (a, b) => a.GetMax(b)),
        new("where is not null", static (a, _) => a.Map(static v => v > 0 ? Text(v) : null).WhereIsNotNull().Map(static s => s.Length)),
        new("not", static (a, _) => a.Map(static v => v > 0).Not().Map(static t => t ? 1 : 0)),
        new("where true", static (a, _) => a.Map(static v => v > 0).WhereTrue().Map(static t => t ? 1 : 0)),
    ];

    /// <summary>Lists the time-based operators under fuzz, each on a delay no test outlives.</summary>
    /// <returns>The named operators.</returns>
    private static AsyncFuzzOperator[] TimedAsyncFuzzOperators() =>
    [
        new("throttle", static (a, _) => a.Throttle(FuzzLongDelay, new ManualTimeProvider())),
        new("throttle distinct", static (a, _) => a.ThrottleDistinct(FuzzLongDelay, new ManualTimeProvider())),
        new("timeout", static (a, _) => a.Timeout(FuzzLongDelay, new ManualTimeProvider())),
        new("timeout fallback", static (a, b) => a.Timeout(FuzzLongDelay, b, new ManualTimeProvider())),
        new("expire", static (a, _) => a.Expire(FuzzLongDelay)),
        new("shift", static (a, _) => a.Shift(TimeSpan.Zero)),
        new("debounce until", static (a, _) => a.DebounceUntil(FuzzLongDelay, static v => v > 0)),
        new("probe", static (a, _) => a.Probe(FuzzLongDelay, new ManualTimeProvider())),
        new("sample", static (a, _) => a.Sample(FuzzLongDelay, new ManualTimeProvider())),
    ];
}
