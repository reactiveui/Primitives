// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Globalization;
using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Primitives.Extensions.Tests;

/// <summary>Fuzzes the extension operators with generated notification scripts and checks the observer rules hold.</summary>
public partial class ReactiveExtensionsTests
{
    /// <summary>The count used by counting operators.</summary>
    private const int FuzzCount = 2;

    /// <summary>The value that threshold operators look for.</summary>
    private const int FuzzProbe = 3;

    /// <summary>The value used as a fallback or seed.</summary>
    private const int FuzzFill = 9;

    /// <summary>The largest disposal point, in notifications sent across both sources.</summary>
    private const int FuzzDisposeLimit = 40;

    /// <summary>A short operator delay, in virtual time.</summary>
    private static readonly TimeSpan FuzzDelay = TimeSpan.FromSeconds(1);

    /// <summary>How far virtual time advances once the scripts have run, past every operator delay.</summary>
    private static readonly TimeSpan FuzzSettle = TimeSpan.FromHours(1);

    /// <summary>Gets the extension operators under fuzz as test data.</summary>
    /// <returns>One factory per operator.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IEnumerable<Func<ExtensionFuzzOperator>> ExtensionFuzzOperators() =>
        ExtensionFuzzOperatorTable().Concat(SourceExtensionFuzzOperators()).Select(static entry => (Func<ExtensionFuzzOperator>)(() => entry));

    /// <summary>
    /// For random scripts on both sources, and a disposal at a random point, the operator never delivers after its end
    /// or after disposal, ends at most once, and never throws back into the sources.
    /// </summary>
    /// <param name="entry">The operator under fuzz.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodDataSource(nameof(ExtensionFuzzOperators))]
    public async Task ExtensionOperatorFollowsTheObserverRulesForAnyScript(ExtensionFuzzOperator entry) =>
        await Assert.That(() => Gen.Select(NotificationScript.Gen, NotificationScript.Gen, Gen.Int[0, FuzzDisposeLimit])
            .Sample((first, second, disposeAt) => FollowsTheRules(entry, first, second, disposeAt))).ThrowsNothing();

    /// <summary>Runs one operator over two scripts, disposing after <paramref name="disposeAt"/> sent notifications.</summary>
    /// <param name="entry">The operator under fuzz.</param>
    /// <param name="first">The script for the primary source.</param>
    /// <param name="second">The script for the second source.</param>
    /// <param name="disposeAt">How many notifications to send before disposing; past the end means never.</param>
    /// <returns>Whether the observer rules held.</returns>
    private static bool FollowsTheRules(ExtensionFuzzOperator entry, NotificationScript first, NotificationScript second, int disposeAt)
    {
        VirtualClock clock = new();
        Signal<int> primary = new();
        Signal<int> other = new();
        ProtocolWitness<int> witness = new();
        var subscription = entry.Build(primary, other, clock).Subscribe(witness);
        ExtensionFuzzFeedCount count = new();
        ExtensionDisposingObserver feed = new(primary, disposeAt, subscription, witness, count);
        ExtensionDisposingObserver otherFeed = new(other, disposeAt, subscription, witness, count);
        InvalidOperationException error = new("Fuzzed failure");
        first.SendTo(feed, error);
        second.SendTo(otherFeed, error);
        clock.AdvanceBy(FuzzSettle);
        subscription.Dispose();
        witness.MarkDisposed();
        subscription.Dispose();
        return witness.FollowedTheRules;
    }

    /// <summary>Formats a value as invariant text.</summary>
    /// <param name="value">The value to format.</param>
    /// <returns>The text.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string Text(int value) => value.ToString(CultureInfo.InvariantCulture);

    /// <summary>Maps a value to a frame character: negative opens a frame, large closes it, anything else is content.</summary>
    /// <param name="value">The value to map.</param>
    /// <returns>The frame character.</returns>
    private static char Bracket(int value)
    {
        if (value < 0)
        {
            return '<';
        }

        return value > FuzzProbe ? '>' : 'x';
    }

    /// <summary>Lists the extension operators under fuzz.</summary>
    /// <returns>The named operators.</returns>
    private static ExtensionFuzzOperator[] ExtensionFuzzOperatorTable() =>
    [
        new("catch and return", static (a, _, _) => a.CatchAndReturn(FuzzFill)),
        new("catch return", static (a, _, _) => a.CatchReturn(FuzzFill)),
        new("catch and return factory", static (a, _, _) => a.CatchAndReturn<int, InvalidOperationException>(static _ => FuzzFill)),
        new("catch ignore", static (a, _, _) => a.CatchIgnore<int, InvalidOperationException>(static _ => { })),
        new("conflate", static (a, _, c) => a.Conflate(FuzzDelay, c)),
        new("debounce immediate", static (a, _, c) => a.DebounceImmediate(FuzzDelay, c)),
        new("debounce until", static (a, _, c) => a.DebounceUntil(FuzzDelay, static v => v > FuzzProbe, c)),
        new("do on dispose", static (a, _, _) => a.DoOnDispose(static () => { })),
        new("do on subscribe", static (a, _, _) => a.DoOnSubscribe(static () => { })),
        new("drop if busy", static (a, _, _) => a.DropIfBusy(static _ => default)),
        new("get max", static (a, b, _) => a.GetMax(b)),
        new("get min", static (a, b, _) => a.GetMin(b)),
        new("scan with initial", static (a, _, _) => a.ScanWithInitial(FuzzFill, static (acc, v) => acc + v)),
        new("where select", static (a, _, _) => a.WhereSelect(static v => v > 0, static v => v * FuzzCount)),
        new("select async", static (a, _, _) => a.SelectAsync(static v => Task.FromResult(v + 1))),
        new("select async sequential", static (a, _, _) => a.SelectAsyncSequential(static v => Task.FromResult(v - 1))),
        new("select async concurrent", static (a, _, _) => a.SelectAsyncConcurrent(Task.FromResult, FuzzCount)),
        new("select latest async", static (a, _, _) => a.SelectLatestAsync(Task.FromResult)),
        new("select constant", static (a, _, _) => a.SelectConstant(FuzzFill)),
        new("latest or default", static (a, _, _) => a.LatestOrDefault(FuzzFill)),
        new("log errors", static (a, _, _) => a.LogErrors(static _ => { })),
        new("observe on if", static (a, _, c) => a.ObserveOnIf(true, c)),
        new("observe on safe", static (a, _, c) => a.ObserveOnSafe(c)),
        new("on error retry", static (a, _, _) => a.OnErrorRetry<int, InvalidOperationException>(static _ => { }, FuzzCount)),
        new("replay last on subscribe", static (a, _, _) => a.ReplayLastOnSubscribe(FuzzFill)),
        new("sample latest", static (a, b, _) => a.SampleLatest(b.Map(static v => (object)v))),
        new("switch if empty", static (a, b, _) => a.SwitchIfEmpty(b)),
        new("take until predicate", static (a, _, _) => a.TakeUntil(static v => v > FuzzFill)),
        new("throttle distinct", static (a, _, c) => a.ThrottleDistinct(FuzzDelay, c)),
        new("throttle first", static (a, _, c) => a.ThrottleFirst(FuzzDelay, c)),
        new("throttle on scheduler", static (a, _, c) => a.ThrottleOnScheduler(FuzzDelay, c)),
        new("wait until", static (a, _, _) => a.WaitUntil(static v => v > 0)),
        new("where is not null", static (a, _, _) => a.WhereIsNotNull()),
        new("buffer until idle", static (a, _, c) => a.BufferUntilIdle(FuzzDelay, c).Map(static values => values.Count)),
        new("buffer until inactive", static (a, _, c) => a.BufferUntilInactive(FuzzDelay, c).Map(static values => values.Count)),
        new("heartbeat", static (a, _, c) => a.Heartbeat(FuzzDelay, c).Map(static _ => 0)),
        new("detect stale", static (a, _, c) => a.DetectStale(FuzzDelay, c).Map(static _ => 0)),
        new("not", static (a, _, _) => a.Map(static v => v > 0).Not().Map(static b => b ? 1 : 0)),
        new("where true", static (a, _, _) => a.Map(static v => v > 0).WhereTrue().Map(static b => b ? 1 : 0)),
        new("where false", static (a, _, _) => a.Map(static v => v > 0).WhereFalse().Map(static b => b ? 1 : 0)),
        new("as signal", static (a, _, _) => a.AsSignal().Map(static _ => 0)),
        new("shuffle", static (a, _, _) => a.Map(static v => new[] { v, v + 1 }).Shuffle().Map(static values => values.Length)),
        new("filter", static (a, _, _) => a.Map(Text).Filter("^-").Map(static s => s.Length)),
        new("buffer until", static (a, _, _) => a.Map(Bracket).BufferUntil('<', '>').Map(static s => s.Length)),
        new(
            "combine latest all true",
            static (a, b, _) => new[] { a.Map(static v => v > 0), b.Map(static v => v > 0) }.CombineLatestValuesAreAllTrue().Map(static t => t ? 1 : 0)),
        new(
            "combine latest all false",
            static (a, b, _) => new[] { a.Map(static v => v > 0), b.Map(static v => v > 0) }.CombineLatestValuesAreAllFalse().Map(static t => t ? 1 : 0)),
    ];

    /// <summary>Forwards a script to a source and disposes the operator's subscription after a set number of notifications.</summary>
    /// <param name="target">The source to forward to.</param>
    /// <param name="disposeAt">How many notifications, counted across both feeds, before disposing.</param>
    /// <param name="subscription">The operator's subscription.</param>
    /// <param name="witness">The witness told when disposal happens.</param>
    /// <param name="count">The notification count shared by both feeds.</param>
    private sealed class ExtensionDisposingObserver(
        IObserver<int> target,
        int disposeAt,
        IDisposable subscription,
        ProtocolWitness<int> witness,
        ExtensionFuzzFeedCount count) : IObserver<int>
    {
        /// <inheritdoc/>
        public void OnNext(int value)
        {
            Step();
            target.OnNext(value);
        }

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            Step();
            target.OnError(error);
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            Step();
            target.OnCompleted();
        }

        /// <summary>Counts a notification and disposes the subscription once the count reaches the disposal point.</summary>
        private void Step()
        {
            count.Sent++;
            if (count.Sent != disposeAt)
            {
                return;
            }

            subscription.Dispose();
            witness.MarkDisposed();
        }
    }

    /// <summary>The notifications sent so far across both feeds.</summary>
    private sealed class ExtensionFuzzFeedCount
    {
        /// <summary>Gets or sets the notifications sent so far.</summary>
        public int Sent { get; set; }
    }

    /// <summary>An extension operator under fuzz, built over two sources and a virtual clock.</summary>
    /// <param name="Name">The operator name, shown in the test name.</param>
    /// <param name="Build">Builds the operator from the primary source, a second source and the clock.</param>
    public sealed record ExtensionFuzzOperator(string Name, Func<IObservable<int>, IObservable<int>, VirtualClock, IObservable<int>> Build)
    {
        /// <inheritdoc/>
        public override string ToString() => Name;
    }
}
