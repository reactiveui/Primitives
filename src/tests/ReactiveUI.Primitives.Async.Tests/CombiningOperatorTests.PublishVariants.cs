// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Runs every way of publishing a sequence through the same connect-and-deliver check.</summary>
public partial class CombiningOperatorTests
{
    /// <summary>Gets every publish operator, with default, explicit and each kind of creation option.</summary>
    /// <returns>One factory per publish variant.</returns>
    public static IEnumerable<Func<PublishVariant>> PublishVariants()
    {
        PublishVariant[] fixedVariants =
        [
            new("Publish", static source => source.Publish(), null),
            new("Publish default options", static source => source.Publish(SignalCreationOptions.Default), null),
            new("StatelessPublish", static source => source.StatelessPublish(), null),
            new("Publish with start value", static source => source.Publish(PublishedInitialValue), PublishedInitialValue),
            new(
                "Publish with start value and default options",
                static source => source.Publish(PublishedInitialValue, BehaviorSignalCreationOptions.Default),
                PublishedInitialValue),
            new("StatelessPublish with start value", static source => source.StatelessPublish(PublishedInitialValue), PublishedInitialValue),
            new("ReplayLatestPublish", static source => source.ReplayLatestPublish(), null),
            new(
                "ReplayLatestPublish default options",
                static source => source.ReplayLatestPublish(ReplayLatestSignalCreationOptions.Default),
                null),
            new("StatelessReplayLatestPublish", static source => source.StatelessReplayLatestPublish(), null),
        ];

        foreach (var variant in fixedVariants)
        {
            yield return () => variant;
        }

        // Each option kind other than the serial, stateful default, which the default-option variants cover.
        (PublishingOption Option, bool Stateless)[] optionKinds =
        [
            (PublishingOption.Concurrent, false),
            (PublishingOption.Serial, true),
            (PublishingOption.Concurrent, true),
        ];

        foreach (var (option, stateless) in optionKinds)
        {
            var label = $"{option}{(stateless ? " stateless" : string.Empty)}";
            PublishVariant plain = new(
                $"Publish {label} options",
                source => source.Publish(new SignalCreationOptions { PublishingOption = option, IsStateless = stateless }),
                null);
            PublishVariant withStart = new(
                $"Publish with start value and {label} options",
                source => source.Publish(
                    PublishedInitialValue,
                    new BehaviorSignalCreationOptions { PublishingOption = option, IsStateless = stateless }),
                PublishedInitialValue);
            PublishVariant replay = new(
                $"ReplayLatestPublish {label} options",
                source => source.ReplayLatestPublish(
                    new ReplayLatestSignalCreationOptions { PublishingOption = option, IsStateless = stateless }),
                null);
            yield return () => plain;
            yield return () => withStart;
            yield return () => replay;
        }
    }

    /// <summary>
    /// Verifies that a subscriber to a published sequence receives the start value, when the variant has one, and
    /// every source value once the sequence is connected.
    /// </summary>
    /// <param name="variant">The publish variant.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(PublishVariants))]
    public async Task WhenAnyPublishVariantIsConnected_ThenTheSubscriberReceivesTheSourceValues(PublishVariant variant)
    {
        var items = await ConnectAndCollectAsync(variant.Publish(SignalAsync.Range(1, PublishedItemCount)));

        if (variant.StartValue is { } start)
        {
            await Assert.That(items[0]).IsEqualTo(start);
        }

        await Assert.That(items).Contains(SampleValue1);
        await Assert.That(items).Contains(SampleValue2);
        await Assert.That(items).Contains(SampleValue3);
    }
}
