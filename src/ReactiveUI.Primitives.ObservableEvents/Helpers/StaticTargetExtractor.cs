// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using ReactiveUI.Primitives.ObservableEvents.Models;

namespace ReactiveUI.Primitives.ObservableEvents.Helpers;

/// <summary>Turns each assembly-level static request attribute into the model of the wrappers it asks for.</summary>
internal static class StaticTargetExtractor
{
    /// <summary>Accepts only assembly-level applications, the one place the request attribute may appear.</summary>
    /// <param name="node">The node the attribute is applied to.</param>
    /// <param name="cancellationToken">A token that cancels the check.</param>
    /// <returns><see langword="true"/> when the attribute is applied to the assembly.</returns>
    internal static bool IsAssemblyAttributeTarget(SyntaxNode node, CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        return node is CompilationUnitSyntax;
    }

    /// <summary>Extracts the static-host requests in one compilation unit, ignoring missing or invalid type arguments.</summary>
    /// <param name="context">The attribute applications the compiler bound to the request attribute.</param>
    /// <param name="cancellationToken">A token that cancels the resolution.</param>
    /// <returns>The requested hosts.</returns>
    internal static EquatableArray<StaticTargetModel> Extract(
        GeneratorAttributeSyntaxContext context,
        CancellationToken cancellationToken)
    {
        var attributes = context.Attributes;
        var models = new List<StaticTargetModel>(attributes.Length);
        var supportsNullableAnnotations = LanguageSupport.SupportsNullableAnnotations(context.SemanticModel.SyntaxTree);
        var wellKnownTypes = WellKnownTypes.From(context.SemanticModel.Compilation);
        foreach (var attribute in attributes)
        {
            // netstandard2.0 has no System.Index, so a list pattern cannot be used here.
            if (attribute.ConstructorArguments.Length != 1
                || attribute.ConstructorArguments[0].Value is not INamedTypeSymbol host)
            {
                continue;
            }

            models.Add(Create(
                host.OriginalDefinition,
                LocationInfo.From(attribute.ApplicationSyntaxReference, cancellationToken),
                supportsNullableAnnotations,
                wellKnownTypes,
                cancellationToken));
        }

        return models.Count == 0 ? EquatableArray<StaticTargetModel>.Empty : new([.. models]);
    }

    /// <summary>Builds the model for a static host, reporting a diagnostic instead when the host is generic.</summary>
    /// <param name="host">The host to expose, reduced to its original definition.</param>
    /// <param name="location">The attribute application, for diagnostics.</param>
    /// <param name="supportsNullableAnnotations">Whether the consumer's language can express an annotation.</param>
    /// <param name="wellKnownTypes">The task types resolved from the consumer compilation.</param>
    /// <param name="cancellationToken">A token that cancels the walk.</param>
    /// <returns>The host model.</returns>
    private static StaticTargetModel Create(
        INamedTypeSymbol host,
        LocationInfo? location,
        bool supportsNullableAnnotations,
        WellKnownTypes wellKnownTypes,
        CancellationToken cancellationToken)
    {
        var identity = host.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        var displayName = host.ToDisplayString();
        var namespaceName = host.ContainingNamespace.IsGlobalNamespace
            ? string.Empty
            : host.ContainingNamespace.ToDisplayString();

        if (host.IsGenericType)
        {
            return new(
                identity,
                displayName,
                namespaceName,
                supportsNullableAnnotations,
                EquatableArray<EventModel>.Empty,
                new([
                    new DiagnosticInfo(
                        DiagnosticWarnings.UnsupportedEvent,
                        location,
                        displayName,
                        DiagnosticWarnings.GenericStaticHostReason),
                ]),
                location);
        }

        var diagnostics = new List<DiagnosticInfo>();
        var events = EventExtractor.Collect(
            new(host, true, null, supportsNullableAnnotations, location, wellKnownTypes),
            diagnostics,
            cancellationToken);

        if (events.IsEmpty)
        {
            diagnostics.Add(new(
                DiagnosticWarnings.NoEvents,
                location,
                DiagnosticWarnings.StaticHostKind,
                displayName));
        }

        return new(
            identity,
            displayName,
            namespaceName,
            supportsNullableAnnotations,
            events,
            diagnostics.Count == 0 ? EquatableArray<DiagnosticInfo>.Empty : new([.. diagnostics]),
            location);
    }
}
