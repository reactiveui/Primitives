// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_TESTS
using ReactiveUI.Primitives.Reactive.Concurrency;
namespace ReactiveUI.Primitives.Maui.Reactive.Tests;
#else
using ReactiveUI.Primitives.Concurrency;
namespace ReactiveUI.Primitives.Maui.Tests;
#endif

/// <summary>Tests of <see cref="SequencerLookup"/> that the plain and System.Reactive flavours share.</summary>
public sealed class SequencerLookupTests
{
    /// <summary>The main sequencer serves its own key.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task MainForReturnsMainForItsOwnKey()
    {
        object key = new();
        object main = new();

        await Assert.That(SequencerLookup.MainFor(key, main, key)).IsSameReferenceAs(main);
    }

    /// <summary>Another key needs a sequencer of its own, even when it is equal to the main key.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task MainForReturnsNullForAnotherKey()
    {
        var mainKey = new string('k', 1);
        var equalKey = new string('k', 1);

        await Assert.That(SequencerLookup.MainFor(equalKey, new object(), mainKey)).IsNull();
    }

    /// <summary>While the main sequencer is unbound, every key needs a sequencer of its own.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task MainForReturnsNullWhileMainIsUnbound() =>
        await Assert.That(SequencerLookup.MainFor<object, object>(new(), null, null)).IsNull();

    /// <summary>A missing key is rejected.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    [Test]
    public async Task MainForRejectsNullKey() =>
        await Assert.That(static () => SequencerLookup.MainFor<object, object>(null!, null, null))
            .ThrowsExactly<ArgumentNullException>();
}
