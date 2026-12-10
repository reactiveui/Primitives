// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text.RegularExpressions;
using ReactiveUI.Primitives.Extensions.Operators;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks how a failed match ends the regex filter.</summary>
public partial class FilterRegexObservableTests
{
    /// <summary>A pattern that backtracks exponentially on a run of 'a' followed by a non-matching character.</summary>
    private const string BacktrackingPattern = "^(a+)+$";

    /// <summary>The input length that makes the backtracking pattern exceed the match timeout.</summary>
    private const int BacktrackingInputLength = 40;

    /// <summary>A failed match sends one error, releases the source and ignores every later notification.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FilterStopsAfterTheFirstMatchFailure()
    {
        Regex regex = new(BacktrackingPattern, RegexOptions.None, TimeSpan.FromMilliseconds(1));
        var input = $"{new string('a', BacktrackingInputLength)}!";
        SyncDirectSource<string> source = new();
        List<string> values = [];
        List<Exception> errors = [];
        var completed = 0;
        using var subscription = new FilterRegexObservable(source, regex).Subscribe(values.Add, errors.Add, () => completed++);

        source.Observer.OnNext(input);
        source.Observer.OnNext(input);
        source.Observer.OnNext("a");
        source.Observer.OnError(new InvalidOperationException("late"));
        source.Observer.OnCompleted();

        await Assert.That(errors.Count).IsEqualTo(1);
        await Assert.That(errors[0]).IsTypeOf<RegexMatchTimeoutException>();
        await Assert.That(values).IsEmpty();
        await Assert.That(completed).IsEqualTo(0);
        await Assert.That(source.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Disposing the subscription releases the source and stops forwarding values.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FilterDisposeReleasesTheSourceOnce()
    {
        SyncDirectSource<string> source = new();
        List<string> values = [];
        var subscription = new FilterRegexObservable(source, "^a").Subscribe(values.Add);

        subscription.Dispose();
        subscription.Dispose();
        source.Observer.OnNext("a");

        await Assert.That(values).IsEmpty();
        await Assert.That(source.DisposeCount).IsEqualTo(1);
    }
}
