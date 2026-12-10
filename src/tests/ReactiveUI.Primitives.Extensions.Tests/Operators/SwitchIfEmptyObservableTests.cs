// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Linq;
using System.Reactive.Subjects;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Tests SwitchIfEmpty error forwarding, completion and disposal.</summary>
public partial class SwitchIfEmptyObservableTests
{
    /// <summary>Sentinel value the fallback observable would emit if it were subscribed.</summary>
    private const int FallbackSentinel = 99;

    /// <summary>Verifies that SwitchIfEmpty forwards source errors without subscribing to the fallback.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSwitchIfEmptySourceErrors_ThenForwardsErrorAndIgnoresFallback()
    {
        Subject<int> source = new();
        var fallbackSubscribed = false;
        var fallback = Observable.Defer(() =>
        {
            fallbackSubscribed = true;
            return Observable.Return(FallbackSentinel);
        });
        Exception? caught = null;
        InvalidOperationException expected = new("source error");
        using var sub = source.SwitchIfEmpty(fallback).Subscribe(
            static _ => { },
            ex => caught = ex);
        source.OnError(expected);
        await Assert.That(caught).IsSameReferenceAs(expected);
        await Assert.That(fallbackSubscribed).IsFalse();
    }

    /// <summary>Verifies that SwitchIfEmpty completes immediately when the source emits at least one value
    /// without subscribing to the fallback.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSwitchIfEmptySourceEmits_ThenCompletesWithoutFallback()
    {
        const int Value = 5;
        Subject<int> source = new();
        var fallbackSubscribed = false;
        var fallback = Observable.Defer(() =>
        {
            fallbackSubscribed = true;
            return Observable.Return(FallbackSentinel);
        });
        List<int> results = [];
        var completed = false;
        using var sub = source.SwitchIfEmpty(fallback).Subscribe(results.Add, () => completed = true);
        source.OnNext(Value);
        source.OnCompleted();
        await Assert.That(results).IsCollectionEqualTo([Value]);
        await Assert.That(completed).IsTrue();
        await Assert.That(fallbackSubscribed).IsFalse();
    }

    /// <summary>Verifies that disposing a SwitchIfEmpty subscription before the source completes stops further emissions.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSwitchIfEmptyDisposed_ThenNoFurtherEmissions()
    {
        Subject<int> source = new();
        Subject<int> fallback = new();
        List<int> results = [];
        var sub = source.SwitchIfEmpty(fallback).Subscribe(results.Add);
        sub.Dispose();
        source.OnCompleted();
        fallback.OnNext(FallbackSentinel);
        await Assert.That(results).IsEmpty();
    }
}
