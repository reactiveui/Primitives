// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Xml.Linq;
using CsCheck;
using Microsoft.CodeAnalysis.CSharp;
using ReactiveUI.Primitives.ObservableEvents.Helpers;

namespace ReactiveUI.Primitives.ObservableEvents.Tests;

/// <summary>Checks escaping against the XML and C# parsers.</summary>
public sealed partial class SymbolHelpersTests
{
    /// <summary>The largest generated XML text.</summary>
    private const int TextLimit = 80;

    /// <summary>Generates XML text with every escaped metacharacter.</summary>
    private static readonly Gen<char> XmlCharacters = Gen.OneOf(
        Gen.Char['a', 'z'],
        Gen.Char['α', 'ω'],
        Gen.Const('&'),
        Gen.Const('<'),
        Gen.Const('>'),
        Gen.Const('"'),
        Gen.Const('\''),
        Gen.Const('\n'));

    /// <summary>XML text round-trips through escaping and parsing, including all five special characters.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EscapedXmlRoundTrips() =>
        await Assert.That(static () => XmlCharacters.Array[0, TextLimit].Sample(static chars =>
        {
            var input = new string(chars);
            var escaped = SymbolHelpers.EscapeXml(input);
            var decoded = XElement.Parse($"<doc>{escaped}</doc>", LoadOptions.PreserveWhitespace).Value;

            return decoded == input
                && (input.Any(static c => c is '&' or '<' or '>' or '"' or '\'') || ReferenceEquals(escaped, input));
        })).ThrowsNothing();

    /// <summary>Reserved words parse as a single escaped identifier and other identifiers stay unchanged.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EscapedKeywordsParseAsIdentifiers() =>
        await Assert.That(static () => Gen.Int[0, TextLimit].Sample(static suffix =>
        {
            var ordinary = $"item{suffix}";
            return SymbolHelpers.EscapeIdentifier(ordinary) == ordinary
                && SyntaxFacts.GetReservedKeywordKinds().All(static kind =>
                {
                    var word = SyntaxFacts.GetText(kind);
                    var token = SyntaxFactory.ParseToken(SymbolHelpers.EscapeIdentifier(word));
                    return token.RawKind == (int)SyntaxKind.IdentifierToken && token.ValueText == word && !token.ContainsDiagnostics;
                });
        })).ThrowsNothing();
}
