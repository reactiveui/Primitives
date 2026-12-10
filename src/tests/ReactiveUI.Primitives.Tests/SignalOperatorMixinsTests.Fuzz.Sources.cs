// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Fuzz table entries for the signal factories and the operators the main table does not list.</summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>How many values the periodic factories deliver before the fuzz entry stops them.</summary>
    private const int FuzzTicks = 4;

    /// <summary>A token that is already cancelled.</summary>
    private static readonly CancellationToken CancelledToken = new(true);

    /// <summary>The gate the lock-based synchronize entry serializes on; each sample runs alone, so one gate serves them all.</summary>
    private static readonly Lock FuzzGate = new();

    /// <summary>
    /// Lists the factories and the remaining operators under fuzz. A factory ignores the two sources, so the generated
    /// scripts only decide where the disposal falls; the clock then runs any scheduled work.
    /// </summary>
    /// <returns>The named operators.</returns>
    private static FuzzOperator[] SourceFuzzOperators() =>
    [
        new("return", static (_, _, _) => Signal.Return(FuzzFill)),
        new("return on clock", static (_, _, c) => Signal.Return(FuzzFill, c)),
        new("emit int", static (_, _, _) => Signal.Emit(FuzzFill)),
        new("emit bool", static (_, _, _) => Signal.Emit(true).Map(static b => b ? 1 : 0)),
        new("emit rx void", static (_, _, _) => Signal.EmitRxVoid().Map(static _ => FuzzFill)),
        new("range", static (_, _, _) => Signal.Range(1, FuzzProbe)),
        new("range on clock", static (_, _, c) => Signal.Range(1, FuzzProbe, c)),
        new("sequence", static (_, _, _) => Signal.Sequence(1, FuzzProbe)),
        new("empty", static (_, _, _) => Signal.Empty<int>()),
        new("empty on clock", static (_, _, c) => Signal.Empty<int>(c)),
        new("none", static (_, _, _) => Signal.None<int>()),
        new("throw", static (_, _, _) => Signal.Throw<int>(new InvalidOperationException("Fuzzed"))),
        new("fail on clock", static (_, _, c) => Signal.Fail<int>(new InvalidOperationException("Fuzzed"), c)),
        new("loop", static (_, _, _) => Signal.Loop(FuzzFill, FuzzProbe)),
        new("repeat", static (_, _, _) => Signal.Repeat(FuzzFill, FuzzProbe)),
        new("every", static (_, _, c) => Signal.Every(FuzzDelay, c).Take(FuzzTicks).Map(static v => (int)v)),
        new("interval", static (_, _, c) => Signal.Interval(FuzzDelay, c).Take(FuzzTicks).Map(static v => (int)v)),
        new("pulse", static (_, _, c) => Signal.Pulse(FuzzDelay, c).Take(FuzzTicks).Map(static v => (int)v)),
        new("after", static (_, _, c) => Signal.After(FuzzDelay, c).Map(static v => (int)v)),
        new("after periodic", static (_, _, c) => Signal.After(FuzzDelay, FuzzDelay, c).Take(FuzzTicks).Map(static v => (int)v)),
        new("timer", static (_, _, c) => Signal.Timer(FuzzDelay, c).Map(static v => (int)v)),
        new("defer", static (a, _, _) => Signal.Defer(() => a)),
        new("defer task", static (a, _, _) => Signal.Defer(() => Task.FromResult(a))),
        new("create", static (a, _, _) => Signal.Create<int>(a.Subscribe)),
        new("create async", static (a, _, _) => Signal.Create<int>(o => Task.FromResult(a.Subscribe(o)))),
        new("create safe", static (a, _, _) => Signal.CreateSafe<int>(a.Subscribe)),
        new("create with state", static (a, _, _) => Signal.CreateWithState<int, IObservable<int>>(a, static (s, o) => s.Subscribe(o))),
        new("start on clock", static (_, _, c) => Signal.Start(static () => FuzzFill, c)),
        new("from async", static (_, _, _) => Signal.FromAsync(static () => Task.FromResult(FuzzFill))),
        new("from async with token", static (_, _, _) => Signal.FromAsync(static _ => Task.FromResult(FuzzFill))),
        new("from task", static (_, _, _) => Signal.FromTask(Task.FromResult(FuzzFill))),
        new("task to signal", static (_, _, _) => Task.FromResult(FuzzFill).ToSignal()),
        new("enumerable on clock", static (_, _, c) => new[] { 1, FuzzCount, FuzzProbe }.ToObservable(c)),
        new("use", static (a, _, _) => Signal.Use(static () => new FlagDisposableStandIn(), _ => a)),
        new("pair", static (a, b, _) => Signal.Pair(a, b, static (x, y) => x + y)),
        new("sync latest pair", static (a, b, _) => Signal.SyncLatest(a, b, static (x, y) => x + y)),
        new("blend static", static (a, b, _) => Signal.Blend(a, b)),
        new("merge enumerable", static (a, b, _) => Signal.Merge((IEnumerable<IObservable<int>>)[a, b])),
        new("recover static", static (a, b, _) => Signal.Recover(a, b)),
        new("blend unique", static (a, b, _) => LinqExtensions.BlendUnique(a, b)),
        new("recover handler", static (a, b, _) => a.Recover(_ => b)),
        new("rescue", static (a, b, _) => a.Rescue(_ => b)),
        new("resume", static (a, b, _) => a.Resume(b)),
        new("auto connect", static (a, _, _) => a.Publish().AutoConnect()),
        new("publish selector", static (a, _, _) => a.Publish(static s => s.Merge(s))),
        new("witness latest on", static (a, _, c) => a.WitnessLatestOn(c)),
        new("time interval", static (a, _, c) => a.TimeInterval(c).Map(static t => t.Value)),
        new("keep not null", static (a, _, _) => a.Map(static v => v % FuzzCount == 0 ? null : v.ToString(System.Globalization.CultureInfo.InvariantCulture)).KeepNotNull().Map(static s => s.Length)),
        new("flat map result", static (a, b, _) => a.FlatMap(_ => b, static (x, y) => x + y)),
        new("select many", static (a, b, _) => a.SelectMany(_ => b)),
        new("select many enumerable", static (a, _, _) => a.SelectMany(static v => new[] { v, v })),
        new("synchronize gate", static (a, _, _) => a.Synchronize(new object())),
        new("chain tasks", static (a, _, _) => a.Map(Task.FromResult).Chain()),
        new("blend enumerable max", static (a, b, _) => ((IEnumerable<IObservable<int>>)[a, b]).Blend(1)),
    ];

    /// <summary>
    /// Lists operator calls that take a specialised path: sources the operator recognises, such as ranges it can
    /// compute without subscribing, and overloads that build a different signal type.
    /// </summary>
    /// <returns>The named operators.</returns>
    private static FuzzOperator[] SpecialisedPathFuzzOperators() =>
    [
        new("range collect array", static (_, _, _) => Signal.Range(1, FuzzProbe).CollectArray().Map(static values => values.Length)),
        new("range collect list", static (_, _, _) => Signal.Range(1, FuzzProbe).CollectList().Map(static values => values.Count)),
        new("range time interval", static (_, _, c) => Signal.Range(1, FuzzProbe).TimeInterval(c).Map(static t => t.Value)),
        new("range combine latest", static (_, _, _) => Signal.Range(1, FuzzProbe).CombineLatest(Signal.Range(1, FuzzCount), static (x, y) => x + y)),
        new("range sync latest", static (_, _, _) => Signal.SyncLatest(Signal.Range(1, FuzzProbe), Signal.Range(1, FuzzCount), static (x, y) => x + y)),
        new("range with latest from", static (_, _, _) => Signal.Range(1, FuzzProbe).WithLatestFrom(Signal.Range(1, FuzzCount), static (x, y) => x + y)),
        new("range fork join", static (_, _, _) => Signal.Range(1, FuzzProbe).ForkJoin(Signal.Range(1, FuzzCount), static (x, y) => x + y)),
        new("combine latest list", static (a, b, _) => new[] { a, b }.CombineLatest().Map(static values => values.Count)),
        new("combine latest list selector", static (a, b, _) => new[] { a, b }.CombineLatest(static values => values.Count)),
        new("prepend then append", static (a, _, _) => a.Prepend(1).Append(FuzzFill)),
        new("take until token", static (a, _, _) => a.TakeUntil(CancellationToken.None)),
        new("take until cancelled token", static (a, _, _) => a.TakeUntil(CancelledToken)),
        new("loop forever then take", static (_, _, _) => Signal.Loop(FuzzFill).Take(FuzzTicks)),
        new("start action on clock", static (_, _, c) => Signal.Start(static () => { }, c).Map(static _ => FuzzFill)),
        new("synchronize lock", static (a, _, _) => a.Synchronize(FuzzGate)),
        new("from async with external token", static (_, _, _) => Signal.FromAsync(static _ => Task.FromResult(FuzzFill), CancellationToken.None)),
        new("cast", static (a, _, _) => a.Map(static v => (object)v).Cast<int>()),
        new("of type", static (a, _, _) => a.Map(static v => v % FuzzCount == 0 ? (object)v : "text").OfType<int>()),
    ];

    /// <summary>A resource whose disposal the use factory owns.</summary>
    private sealed class FlagDisposableStandIn : IDisposable
    {
        /// <inheritdoc/>
        public void Dispose()
        {
        }
    }
}
