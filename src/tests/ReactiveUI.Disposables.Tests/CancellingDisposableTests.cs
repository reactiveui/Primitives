// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests argument validation of <see cref="CancellingDisposable"/>.</summary>
public sealed class CancellingDisposableTests
{
    /// <summary>A null cancellation source is rejected.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Constructor_NullSource_ThrowsArgumentNull() =>
        await Assert.That(static () => new CancellingDisposable(null!)).ThrowsExactly<ArgumentNullException>();
}
