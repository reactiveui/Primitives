// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Tests for <see cref="ConcurrentWitnessCallsException"/>.</summary>
public sealed class ConcurrentWitnessCallsExceptionTests
{
    /// <summary>Verifies concurrent observer exception constructors preserve messages and inner exceptions.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenConcurrentObserverCallsExceptionConstructed_ThenStateIsPreserved()
    {
        const string CustomMessage = "custom concurrent observer call";
        InvalidOperationException inner = new("inner concurrent observer call");
        ConcurrentWitnessCallsException defaultException = new();
        ConcurrentWitnessCallsException messageException = new(CustomMessage);
        ConcurrentWitnessCallsException nestedException = new(CustomMessage, inner);
        await Assert.That(defaultException.Message.Contains("Concurrent calls", StringComparison.Ordinal)).IsTrue();
        await Assert.That(messageException.Message).IsEqualTo(CustomMessage);
        await Assert.That(nestedException.Message).IsEqualTo(CustomMessage);
        await Assert.That(nestedException.InnerException).IsSameReferenceAs(inner);
    }

    /// <summary>For any message, with or without an inner exception, the exception keeps both exactly.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task ConstructorsKeepTheMessageAndInnerExceptionForAnyText() =>
        await Assert.That(static () => Gen.Select(Gen.String, Gen.Bool).Sample(static (message, withInner) =>
        {
            InvalidOperationException? inner = withInner ? new(message) : null;
            ConcurrentWitnessCallsException exception = inner is null ? new(message) : new(message, inner);
            return exception.Message == message && ReferenceEquals(exception.InnerException, inner);
        })).ThrowsNothing();
}
