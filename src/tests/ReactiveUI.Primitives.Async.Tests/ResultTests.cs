// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Tests for <see cref="Result"/>.</summary>
public sealed class ResultTests
{
    /// <summary>Verifies result string formatting for success and failure cases.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenResultFormatted_ThenStatusStringIsReturned()
    {
        InvalidOperationException error = new("result-format-failure");
        await Assert.That(Result.Success.ToString()).IsEqualTo("Success");
        await Assert.That(new Result(error).ToString()).IsEqualTo("Failure{result-format-failure}");
    }
}
