// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.CodeAnalysis;

namespace ReactiveUI.Primitives.ArityOperators.Generator;

/// <summary>Recognises the overloads that combine several sources, and writes the call that sums their values.</summary>
internal static class ArityOverloadMatcher
{
    /// <summary>The fewest sources an overload must take to count as arity-based.</summary>
    private const int MinSources = 2;

    /// <summary>
    /// Matches a public static method that takes two or more sources of one generic type, each over its own method
    /// type parameter, followed by either a selector over every source or nothing (a tuple result).
    /// </summary>
    /// <param name="method">The candidate method.</param>
    /// <param name="operators">The fully qualified type to call the method on.</param>
    /// <param name="operatorsName">The short type name shown in test results.</param>
    /// <param name="projection">The fully qualified type whose <c>Select</c> sums a tuple result.</param>
    /// <param name="int32">The <see cref="int"/> type, used to close the source type.</param>
    /// <returns>The table entry, or <see langword="null"/> when the method is not an arity-based overload.</returns>
    internal static ArityOverload? Match(
        IMethodSymbol method,
        string operators,
        string operatorsName,
        string projection,
        ITypeSymbol int32)
    {
        if (!method.IsStatic || method.DeclaredAccessibility != Accessibility.Public)
        {
            return null;
        }

        var sources = CountLeadingSources(method, out var sourceDefinition);
        if (sourceDefinition is null || !HasArityShape(method, sources, sourceDefinition, out var isTuple))
        {
            return null;
        }

        var call = $"{operators}.{method.Name}({SourceArguments(sources)}";
        var combine = isTuple
            ? $"{projection}.Select({call}), static t => {TupleSum(sources)})"
            : $"{call}, static ({ValueNames(sources)}) => {ValueSum(sources)})";
        var suffix = isTuple && method.Name.IndexOf("Tuple", StringComparison.Ordinal) < 0 ? " tuple" : string.Empty;
        return new(
            sourceDefinition.Construct(int32).ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
            sourceDefinition.Name.TrimStart('I'),
            $"{operatorsName}.{method.Name}{suffix} {sources}",
            sources,
            combine);
    }

    /// <summary>
    /// Checks the method takes enough sources, returns a source, and ends with either a selector over every source
    /// or nothing at all.
    /// </summary>
    /// <param name="method">The candidate method.</param>
    /// <param name="sources">The number of leading source parameters.</param>
    /// <param name="sourceDefinition">The open source type.</param>
    /// <param name="isTuple">Set when the overload has no selector and returns a tuple.</param>
    /// <returns><see langword="true"/> for an arity-based overload.</returns>
    private static bool HasArityShape(IMethodSymbol method, int sources, INamedTypeSymbol sourceDefinition, out bool isTuple)
    {
        var trailing = method.Parameters.Length - sources;
        isTuple = trailing == 0;
        if (sources < MinSources || !ReturnsSource(method.ReturnType, sourceDefinition))
        {
            return false;
        }

        return isTuple || (trailing == 1 && IsSelectorOver(method.Parameters[sources].Type, sources));
    }

    /// <summary>Counts the leading parameters that are one generic source type over a method type parameter each.</summary>
    /// <param name="method">The candidate method.</param>
    /// <param name="sourceDefinition">The open source type the parameters share, or <see langword="null"/>.</param>
    /// <returns>The number of leading source parameters.</returns>
    private static int CountLeadingSources(IMethodSymbol method, out INamedTypeSymbol? sourceDefinition)
    {
        sourceDefinition = null;
        var count = 0;
        foreach (var parameter in method.Parameters)
        {
            if (parameter.Type is not INamedTypeSymbol { TypeArguments.Length: 1 } named
                || named.TypeArguments[0] is not ITypeParameterSymbol { TypeParameterKind: TypeParameterKind.Method })
            {
                break;
            }

            sourceDefinition ??= named.OriginalDefinition;
            if (!SymbolEqualityComparer.Default.Equals(named.OriginalDefinition, sourceDefinition))
            {
                break;
            }

            count++;
        }

        return count;
    }

    /// <summary>Checks the method returns the source type, or a type that implements it.</summary>
    /// <param name="returnType">The method's return type.</param>
    /// <param name="sourceDefinition">The open source type.</param>
    /// <returns><see langword="true"/> when the result can be used as a source.</returns>
    private static bool ReturnsSource(ITypeSymbol returnType, INamedTypeSymbol sourceDefinition)
    {
        if (SymbolEqualityComparer.Default.Equals(returnType.OriginalDefinition, sourceDefinition))
        {
            return true;
        }

        foreach (var implemented in returnType.AllInterfaces)
        {
            if (SymbolEqualityComparer.Default.Equals(implemented.OriginalDefinition, sourceDefinition))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Checks the parameter is a <c>Func</c> taking one value from each source.</summary>
    /// <param name="type">The parameter type.</param>
    /// <param name="sources">The number of sources.</param>
    /// <returns><see langword="true"/> for a selector over every source.</returns>
    private static bool IsSelectorOver(ITypeSymbol type, int sources) =>
        type is INamedTypeSymbol { Name: "Func" } func && func.TypeArguments.Length == sources + 1;

    /// <summary>Writes <c>sources[0], sources[1], ...</c>.</summary>
    /// <param name="count">The number of sources.</param>
    /// <returns>The argument list.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string SourceArguments(int count) => Join(count, ", ", "sources[", "]");

    /// <summary>Writes the selector parameters <c>v0, v1, ...</c>.</summary>
    /// <param name="count">The number of sources.</param>
    /// <returns>The parameter list.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string ValueNames(int count) => Join(count, ", ", "v", string.Empty);

    /// <summary>Writes the selector body <c>v0 + v1 + ...</c>.</summary>
    /// <param name="count">The number of sources.</param>
    /// <returns>The sum expression.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string ValueSum(int count) => Join(count, " + ", "v", string.Empty);

    /// <summary>Writes the tuple sum <c>t.Item1 + t.Item2 + ...</c>.</summary>
    /// <param name="count">The number of tuple elements.</param>
    /// <returns>The sum expression.</returns>
    private static string TupleSum(int count)
    {
        StringBuilder builder = new();
        for (var item = 1; item <= count; item++)
        {
            _ = builder.Append(item == 1 ? string.Empty : " + ").Append("t.Item").Append(item);
        }

        return builder.ToString();
    }

    /// <summary>Joins <paramref name="count"/> zero-based indexes, each wrapped in a prefix and suffix.</summary>
    /// <param name="count">The number of items.</param>
    /// <param name="separator">The text between items.</param>
    /// <param name="prefix">The text before each index.</param>
    /// <param name="suffix">The text after each index.</param>
    /// <returns>The joined text.</returns>
    private static string Join(int count, string separator, string prefix, string suffix)
    {
        StringBuilder builder = new();
        for (var index = 0; index < count; index++)
        {
            _ = builder.Append(index == 0 ? string.Empty : separator).Append(prefix).Append(index).Append(suffix);
        }

        return builder.ToString();
    }
}
