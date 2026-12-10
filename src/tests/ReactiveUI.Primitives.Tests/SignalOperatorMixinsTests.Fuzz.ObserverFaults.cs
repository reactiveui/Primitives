// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks that an operator hands an observer's throw from <c>OnError</c> back to the caller rather than dropping it.</summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>The most values a generated prefix sends before the failure.</summary>
    private const int FaultPrefixLength = 6;

    /// <summary>The repeat, retry and batch size the rows use.</summary>
    private const int FaultRepeats = 2;

    /// <summary>Gets every operator that forwards a failure synchronously during subscription.</summary>
    /// <returns>One row per operator.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IEnumerable<Func<FailingOperator>> FailingOperators() =>
        new FailingOperator[]
        {
            new("fail", static (_, fail) => fail),
            new("concat", static (prefix, fail) => prefix.Concat(fail)),
            new("concat of sources", static (prefix, fail) => new[] { prefix, fail }.ToObservable().Concat()),
            new("merge", static (prefix, fail) => prefix.Merge(fail)),
            new("merge of sources", static (prefix, fail) => new[] { prefix, fail }.Merge()),
            new("select many", static (prefix, fail) => prefix.Concat(Signal.Return(0)).SelectMany(_ => fail)),
            new("switch", static (_, fail) => new[] { fail }.ToObservable().Switch()),
            new("catch to a failure", static (_, fail) => fail.Catch<int, Exception>(_ => fail)),
            new("zip", static (prefix, fail) => prefix.Concat(Signal.Never<int>()).Zip(fail, static (x, y) => x + y)),
            new("combine latest", static (prefix, fail) => prefix.CombineLatest(fail, static (x, y) => x + y)),
            new("amb", static (prefix, fail) => new[] { fail, prefix }.ToObservable().Amb()),
            new("start with", static (_, fail) => fail.StartWith(1)),
            new("retry", static (_, fail) => fail.Retry(FaultRepeats)),
            new("repeat", static (prefix, fail) => prefix.Concat(fail).Repeat(FaultRepeats)),
            new("repeat into a failing select many", static (prefix, fail) => prefix.Concat(Signal.Return(0)).Repeat(FaultRepeats).SelectMany(_ => fail)),
            new("map", static (prefix, fail) => prefix.Concat(fail).Select(static x => x)),
            new("keep", static (prefix, fail) => prefix.Concat(fail).Where(static x => x > 0)),
            new("take", static (prefix, fail) => prefix.Concat(fail).Take(FaultPrefixLength + 1)),
            new("skip", static (prefix, fail) => prefix.Concat(fail).Skip(1)),
            new("distinct", static (prefix, fail) => prefix.Concat(fail).Distinct()),
            new("scan", static (prefix, fail) => prefix.Concat(fail).Scan(0, static (total, x) => total + x)),
            new("buffer", static (prefix, fail) => prefix.Concat(fail).Buffer(FaultRepeats).Select(static batch => batch.Count)),
            new("publish ref count", static (prefix, fail) => prefix.Concat(fail).Publish().RefCount()),
            new("replay ref count", static (prefix, fail) => prefix.Concat(fail).Replay().RefCount()),
            new("defer", static (_, fail) => Signal.Defer(() => fail)),
            new("using", static (_, fail) => Signal.Using(static () => EmptyDisposable.Instance, _ => fail)),
            new("finally", static (prefix, fail) => prefix.Concat(fail).Finally(static () => { })),
            new("do", static (prefix, fail) => prefix.Concat(fail).Do(static _ => { })),
            new("materialize and dematerialize", static (prefix, fail) => prefix.Concat(fail).Materialize().Dematerialize()),
            new("to list", static (prefix, fail) => prefix.Concat(fail).ToList().Select(static list => list.Count)),
            new("count", static (prefix, fail) => prefix.Concat(fail).Count()),
            new("take until", static (prefix, fail) => prefix.Concat(fail).TakeUntil(Signal.Never<int>())),
            new("with latest from", static (prefix, fail) => fail.WithLatestFrom(prefix, static (x, y) => x + y)),
            new("group by", static (prefix, fail) => prefix.Concat(fail).GroupBy(static x => x).SelectMany(static group => group)),
            new("window", static (prefix, fail) => prefix.Concat(fail).Window(FaultRepeats).SelectMany(static window => window)),
        }.Select(static row => (Func<FailingOperator>)(() => row));

    /// <summary>For any values before a synchronous failure, an observer that throws from <c>OnError</c> gets that exact throw back.</summary>
    /// <param name="row">The operator under test.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodDataSource(nameof(FailingOperators))]
    public async Task AnObserverThrowFromOnErrorReachesTheCallerForAnyValues(FailingOperator row) =>
        await Assert.That(() => Gen.Int.Array[0, FaultPrefixLength].Sample(values =>
        {
            InvalidOperationException error = new("Fuzzed observer failure");
            try
            {
                using var subscription = row.Build(values.ToObservable(), Signal.Fail<int>(error))
                    .Subscribe(static _ => { }, static thrown => throw thrown, static () => { });
                return false;
            }
            catch (InvalidOperationException thrown)
            {
                return ReferenceEquals(thrown, error);
            }
        })).ThrowsNothing();

    /// <summary>
    /// For any values sent before a source completes later, an observer's throw from the ending that completion starts
    /// reaches whoever completed the source, for <c>Concat</c> into a failure and for <c>Repeat</c> into a completion.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AnObserverThrowAfterALaterCompletionReachesTheCompleterForAnyValues() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, FaultPrefixLength], Gen.Bool).Sample(static (values, repeat) =>
        {
            InvalidOperationException error = new("Fuzzed observer failure");
            using Signal<int> source = new();
            var built = repeat ? source.Repeat(FaultRepeats) : source.Concat(Signal.Fail<int>(error));
            using var subscription = built.Subscribe(static _ => { }, static thrown => throw thrown, () => throw error);
            foreach (var value in values)
            {
                source.OnNext(value);
            }

            try
            {
                source.OnCompleted();
                return false;
            }
            catch (InvalidOperationException thrown)
            {
                return ReferenceEquals(thrown, error);
            }
        })).ThrowsNothing();

    /// <summary>An operator built from a prefix of values and a source that fails during subscription.</summary>
    /// <param name="Name">The operator name shown in the test name.</param>
    /// <param name="Build">Builds the operator from the prefix and the failing source.</param>
    public sealed record FailingOperator(string Name, Func<IObservable<int>, IObservable<int>, IObservable<int>> Build)
    {
        /// <inheritdoc/>
        public override string ToString() => Name;
    }
}
