// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Tests TakeUntilInclusive matching, errors and predicate failures.</summary>
public class TakeUntilInclusiveObservableTests
{
    /// <summary>Message used for synthesised source exceptions across the error-propagation tests.</summary>
    private const string SourceErrorMessage = "source error";

    /// <summary>Sample value 1 used by the predicate-walk tests.</summary>
    private const int Sample1 = 1;

    /// <summary>Sample value 2 used by the predicate-walk tests.</summary>
    private const int Sample2 = 2;

    /// <summary>Sample value 3 used by the predicate-walk tests (also the inclusive match boundary).</summary>
    private const int Sample3 = 3;

    /// <summary>Sample value 4 used by the predicate-walk tests (ignored once the match completes).</summary>
    private const int Sample4 = 4;

    /// <summary>Match threshold large enough that no Sample value satisfies the predicate.</summary>
    private const int NoMatchThreshold = 100;

    /// <summary>Verifies that <c>TakeUntilInclusive</c> emits the matching element then completes.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenTakeUntilInclusivePredicateMatches_ThenEmitsThroughMatchAndCompletes()
    {
        Subject<int> subject = new();
        List<int> results = [];
        var completed = false;
        using var sub = subject.TakeUntil(static x => x >= Sample3).Subscribe(results.Add, () => completed = true);
        subject.OnNext(Sample1);
        subject.OnNext(Sample2);
        subject.OnNext(Sample3);
        subject.OnNext(Sample4);
        await Assert.That(results).IsCollectionEqualTo([Sample1, Sample2, Sample3]);
        await Assert.That(completed).IsTrue();
    }

    /// <summary>Verifies that <c>TakeUntilInclusive</c> forwards source errors.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenTakeUntilInclusiveSourceErrors_ThenForwardsError()
    {
        Subject<int> subject = new();
        Exception? caught = null;
        InvalidOperationException expected = new(SourceErrorMessage);
        using var sub = subject.TakeUntil(static x => x >= NoMatchThreshold).Subscribe(
            static _ => { },
            ex => caught = ex);
        subject.OnNext(Sample1);
        subject.OnError(expected);
        await Assert.That(caught).IsSameReferenceAs(expected);
    }

    /// <summary>Verifies that a throwing predicate on <c>TakeUntilInclusive</c> surfaces as OnError.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task WhenTakeUntilInclusivePredicateThrows_ThenForwardsError() =>
        SelectorFaultAssertions.ThrowingPredicateForwardsErrorAsync(static (source, predicate) => source.TakeUntil(predicate));

    /// <summary>Verifies that <c>TakeUntilInclusive</c> completes when the source completes before any match.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenTakeUntilInclusiveSourceCompletesBeforeMatch_ThenCompletes()
    {
        Subject<int> subject = new();
        List<int> results = [];
        var completed = false;
        using var sub = subject.TakeUntil(static x => x >= NoMatchThreshold)
            .Subscribe(results.Add, () => completed = true);
        subject.OnNext(Sample1);
        subject.OnNext(Sample2);
        subject.OnCompleted();
        await Assert.That(results).IsCollectionEqualTo([Sample1, Sample2]);
        await Assert.That(completed).IsTrue();
    }
}
