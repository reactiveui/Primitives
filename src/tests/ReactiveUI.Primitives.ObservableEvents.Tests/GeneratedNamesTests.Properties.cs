// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using Microsoft.CodeAnalysis.CSharp;
using ReactiveUI.Primitives.ObservableEvents.CodeGeneration;

namespace ReactiveUI.Primitives.ObservableEvents.Tests;

/// <summary>Checks generated names for arbitrary identities.</summary>
public sealed partial class GeneratedNamesTests
{
    /// <summary>The maximum length of an identity before adding punctuation.</summary>
    private const int IdentityLimit = 40;

    /// <summary>Names are legal and deterministic regardless of the input's UTF-16 contents.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task GeneratedNamesAreLegalAndRetainPunctuationIdentity() =>
        await Assert.That(static () => Gen.Char.Array[0, IdentityLimit].Sample(static chars =>
        {
            var identity = new string(chars);
            var wrapper = GeneratedNames.WrapperName(identity);
            var instanceHint = GeneratedNames.InstanceHintName(identity);
            var staticHint = GeneratedNames.StaticHintName(identity);

            return SyntaxFacts.IsValidIdentifier(wrapper)
                && IsLegalHint(instanceHint) && IsLegalHint(staticHint)
                && wrapper == GeneratedNames.WrapperName(identity)
                && instanceHint == GeneratedNames.InstanceHintName(identity)
                && staticHint == GeneratedNames.StaticHintName(identity)
                && GeneratedNames.WrapperName($"{identity}.") != GeneratedNames.WrapperName($"{identity}:")
                && GeneratedNames.InstanceHintName($"{identity}.") != GeneratedNames.InstanceHintName($"{identity}:");
        })).ThrowsNothing();

    /// <summary>Checks a hint is a portable file name rather than a path.</summary>
    /// <param name="hint">The generated hint.</param>
    /// <returns>Whether every character is allowed on the supported platforms.</returns>
    private static bool IsLegalHint(string hint) =>
        hint.EndsWith(".g.cs", StringComparison.Ordinal)
        && hint.All(static character => char.IsLetterOrDigit(character) || character is '_' or '.');
}
