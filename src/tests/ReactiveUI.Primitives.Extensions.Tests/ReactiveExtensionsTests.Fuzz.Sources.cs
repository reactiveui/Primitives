// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Extensions.Operators;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Extensions.Tests;

/// <summary>Fuzz table entries for the extension factories and operators the main table does not list.</summary>
public partial class ReactiveExtensionsTests
{
    /// <summary>How many values the periodic factories deliver before the fuzz entry stops them.</summary>
    private const int FuzzTicks = 4;

    /// <summary>The most values in a generated list for the subscription-helper property.</summary>
    private const int FuzzListLength = 8;

    /// <summary>
    /// For any list of values sent synchronously, the subscription helpers see the same values as a plain subscribe:
    /// the async and synchronous subscribe forms see every value in order, the hot task helpers return the first
    /// value, and <c>SubscribeGetValue</c> returns the last value sent during the subscribe call.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SubscriptionHelpersSeeTheValuesAPlainSubscribeSees() =>
        await Assert.That(static () => Gen.Int.Array[1, FuzzListLength].Sample(static values =>
        {
            var source = values.ToObservable();
            List<int> asyncSeen = [];
            List<int> syncSeen = [];
            using (source.SubscribeAsync(v =>
            {
                asyncSeen.Add(v);
                return default;
            }))
            using (source.SubscribeSynchronous(v =>
            {
                syncSeen.Add(v);
                return default;
            }))
            {
                var hot = source.ToHotTask();
                var hotValue = source.ToHotValueTask();
                return asyncSeen.SequenceEqual(values)
                    && syncSeen.SequenceEqual(values)
                    && hot.IsCompletedSuccessfully && hot.Result == values[0]
                    && hotValue.IsCompletedSuccessfully && hotValue.Result == values[0]
                    && source.SubscribeGetValue() == values[^1];
            }
        })).ThrowsNothing();

    /// <summary>For any list of values pushed into a read-only behaviour, a late subscriber sees only the latest one.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ReadOnlyBehaviorReplaysTheLatestValueForAnyPushes() =>
        await Assert.That(static () => Gen.Int.Array[0, FuzzListLength].Sample(static values =>
        {
            var (observable, observer) = ReactiveExtensions.ToReadOnlyBehavior(FuzzFill);
            foreach (var value in values)
            {
                observer.OnNext(value);
            }

            List<int> seen = [];
            using var subscription = observable.Subscribe(seen.Add);
            return seen.Count == 1 && seen[0] == (values.Length == 0 ? FuzzFill : values[^1]);
        })).ThrowsNothing();

    /// <summary>
    /// Lists the extension factories and the remaining operators under fuzz. A factory ignores the two sources, so the
    /// generated scripts only decide where the disposal falls; the clock then runs any scheduled work.
    /// </summary>
    /// <returns>The named operators.</returns>
    private static ExtensionFuzzOperator[] SourceExtensionFuzzOperators() =>
    [
        new("observe on if false", static (a, _, c) => a.ObserveOnIf(false, c)),
        new("observe on if either", static (a, _, c) => a.ObserveOnIf(true, c, c)),
        new("observe on if signal", static (a, b, c) => a.ObserveOnIf(b.Map(static v => v > 0), c)),
        new("run all", static (a, b, _) => new[] { a.Map(static _ => RxVoid.Default), b.Map(static _ => RxVoid.Default) }.RunAll().Map(static _ => 0)),
        new("schedule", static (a, _, c) => a.Schedule(FuzzDelay, c)),
        new("schedule function", static (a, _, c) => a.Schedule(c, static v => v + 1)),
        new("schedule action", static (a, _, c) => a.Schedule(FuzzDelay, c, static _ => { })),
        new("schedule absolute", static (a, _, c) => a.Schedule(DateTimeOffset.UnixEpoch, c)),
        new("schedule value", static (_, _, c) => FuzzFill.ScheduleValue(FuzzDelay, c)),
        new("schedule value function", static (_, _, c) => FuzzFill.ScheduleValue(c, static v => v + 1)),
        new("start action", static (_, _, c) => ((Action)(static () => { })).Start(c).Map(static _ => 0)),
        new("start function", static (_, _, c) => ReactiveExtensions.Start(static () => FuzzFill, c)),
        new("throttle until true", static (a, _, c) => new ThrottleUntilTrueObservable<int>(a, FuzzDelay, static v => v > FuzzProbe, c)),
        new("using action", static (_, _, c) => new FlagDisposable().Using(static _ => { }, c).Map(static _ => 0)),
        new("using function", static (_, _, c) => new FlagDisposable().Using(static d => d.IsDisposed ? 0 : 1, c)),
        new("while", static (_, _, c) => ((Func<bool>)(static () => false)).While(static () => { }, c).Map(static _ => 0)),
        new("sync timer", static (_, _, c) => FuzzDelay.SyncTimer(c).Take(FuzzTicks).Map(static _ => 0)),
        new("catch ignore all", static (a, _, _) => a.Map(static v => (int?)v).CatchIgnore().Map(static v => v ?? 0)),
        new("pairwise", static (a, _, _) => a.Pairwise().Map(static p => p.Previous + p.Current)),
        new("skip while null", static (a, _, _) => a.Map(static v => v % FuzzCount == 0 ? null : Text(v)).SkipWhileNull().Map(static s => s?.Length ?? 0)),
        new("try select", static (a, _, _) => a.TrySelect(static v => v > 0 ? Text(v) : null).Map(static s => s.Length)),
        new("synchronize synchronous", static (a, _, _) => a.SynchronizeSynchronous().Map(static pair => ReleaseAndReturn(pair.Sync, pair.Value))),
        new("synchronize async", static (a, _, _) => a.SynchronizeAsync().Map(static pair => ReleaseAndReturn(pair.Sync, pair.Value))),
        new("select many then", static (a, b, _) => a.SelectManyThen(_ => b, Signal.Return)),
        new("observables return", static (a, _, _) => a.SelectManyThen(static _ => Observables.Return(FuzzFill), Observables.Return)),
        new("cached unit default", static (a, _, _) => a.SelectManyThen(static _ => CachedObservables.UnitDefault, static _ => Observables.Return(FuzzFill))),
        new("first match from candidates", static (a, b, _) => new[] { 1, FuzzCount }.FirstMatchFromCandidates(k => k == 1 ? a : b, static v => v, static v => v > 0, FuzzFill)),
    ];

    /// <summary>Releases the gate a synchronize operator handed out and returns the value it guarded.</summary>
    /// <param name="sync">The gate to release.</param>
    /// <param name="value">The guarded value.</param>
    /// <returns>The value.</returns>
    private static int ReleaseAndReturn(IDisposable sync, int value)
    {
        sync.Dispose();
        return value;
    }
}
