// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using Rx = System.Reactive.Linq.Observable;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks fallback selection for empty, nonempty and failed sources.</summary>
public partial class SwitchIfEmptyObservableTests
{
    /// <summary>The maximum length of a source or fallback.</summary>
    private const int InputLimit = 20;

    /// <summary>Only successful empty completion subscribes to the fallback.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SwitchIfEmptyChoosesTheFallbackOnlyOnEmptyCompletion() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, InputLimit], Gen.Int.Array[0, InputLimit], Gen.Bool)
            .Sample(static (values, replacement, fail) =>
            {
                var fallbackSubscriptions = 0;
                var fallback = Rx.Defer(() =>
                {
                    fallbackSubscriptions++;
                    return replacement.FromArray();
                });
                var error = new InvalidOperationException("Source failed");
                var source = values.FromArray();
                var input = fail ? Rx.Concat(source, Rx.Throw<int>(error)) : source;
                List<int> actual = [];
                var completed = 0;
                Exception? failure = null;
                using var subscription = input.SwitchIfEmpty(fallback).Subscribe(actual.Add, ex => failure = ex, () => completed++);
                var useFallback = !fail && values.Length == 0;

                return fallbackSubscriptions == (useFallback ? 1 : 0)
                    && actual.SequenceEqual(useFallback ? replacement : values)
                    && failure == (fail ? error : null)
                    && completed == (fail ? 0 : 1);
            })).ThrowsNothing();
}
