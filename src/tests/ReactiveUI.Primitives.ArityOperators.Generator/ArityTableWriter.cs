// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text;
using Microsoft.CodeAnalysis;

namespace ReactiveUI.Primitives.ArityOperators.Generator;

/// <summary>Reads the <c>ArityOperatorSource</c> attributes on the assembly and writes the operator table source.</summary>
internal static class ArityTableWriter
{
    /// <summary>The metadata name of the attribute the generator injects.</summary>
    private const string AttributeName = "ReactiveUI.Primitives.ArityOperators.Generation.ArityOperatorSourceAttribute";

    /// <summary>The constructor argument that holds the method names.</summary>
    private const int MethodsArgument = 1;

    /// <summary>Writes the table for every overload the assembly's attributes name.</summary>
    /// <param name="compilation">The support assembly's compilation.</param>
    /// <param name="cancellationToken">Stops the work when the compilation changes again.</param>
    /// <returns>The generated source.</returns>
    internal static string Write(Compilation compilation, CancellationToken cancellationToken)
    {
        var attribute = compilation.GetTypeByMetadataName(AttributeName);
        var int32 = compilation.GetSpecialType(SpecialType.System_Int32);
        List<ArityOverload> overloads = [];
        List<string> errors = [];
        foreach (var data in compilation.Assembly.GetAttributes())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (attribute is not null && SymbolEqualityComparer.Default.Equals(data.AttributeClass, attribute))
            {
                AddOverloads(data, int32, overloads, errors);
            }
        }

        return Render(overloads, errors);
    }

    /// <summary>Adds the overloads one attribute names, recording an error for a method with none.</summary>
    /// <param name="data">The attribute.</param>
    /// <param name="int32">The <see cref="int"/> type.</param>
    /// <param name="overloads">Receives the matched overloads.</param>
    /// <param name="errors">Receives a message for every method name that matched nothing.</param>
    private static void AddOverloads(AttributeData data, ITypeSymbol int32, List<ArityOverload> overloads, List<string> errors)
    {
        if (data.ConstructorArguments.Length <= MethodsArgument || data.ConstructorArguments[0].Value is not INamedTypeSymbol type)
        {
            return;
        }

        var operators = CloseOverInt(type, int32);
        var projection = ReadProjection(data, int32) ?? operators;
        var operatorsText = operators.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        var projectionText = projection.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        var operatorsName = operators.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat);
        foreach (var method in data.ConstructorArguments[MethodsArgument].Values)
        {
            if (method.Value is string name
                && AddMethodOverloads(operators, name, operatorsText, operatorsName, projectionText, int32, overloads) == 0)
            {
                errors.Add($"{operatorsName}.{name} has no overload that combines two or more sources.");
            }
        }
    }

    /// <summary>Reads the attribute's <c>TupleProjection</c> type, closed over <see cref="int"/>.</summary>
    /// <param name="data">The attribute.</param>
    /// <param name="int32">The <see cref="int"/> type.</param>
    /// <returns>The projection type, or <see langword="null"/> when the attribute does not set one.</returns>
    private static INamedTypeSymbol? ReadProjection(AttributeData data, ITypeSymbol int32)
    {
        foreach (var named in data.NamedArguments)
        {
            if (named.Key == "TupleProjection" && named.Value.Value is INamedTypeSymbol projection)
            {
                return CloseOverInt(projection, int32);
            }
        }

        return null;
    }

    /// <summary>Adds every arity-based overload of one method name.</summary>
    /// <param name="operators">The type that declares the method.</param>
    /// <param name="name">The method name.</param>
    /// <param name="operatorsText">The fully qualified type to call the method on.</param>
    /// <param name="operatorsName">The short type name shown in test results.</param>
    /// <param name="projectionText">The fully qualified type whose <c>Select</c> sums a tuple result.</param>
    /// <param name="int32">The <see cref="int"/> type.</param>
    /// <param name="overloads">Receives the matched overloads.</param>
    /// <returns>The number of overloads added.</returns>
    private static int AddMethodOverloads(
        INamedTypeSymbol operators,
        string name,
        string operatorsText,
        string operatorsName,
        string projectionText,
        ITypeSymbol int32,
        List<ArityOverload> overloads)
    {
        var added = 0;
        foreach (var member in operators.GetMembers(name))
        {
            if (member is not IMethodSymbol candidate
                || ArityOverloadMatcher.Match(candidate, operatorsText, operatorsName, projectionText, int32) is not { } overload)
            {
                continue;
            }

            overloads.Add(overload);
            added++;
        }

        return added;
    }

    /// <summary>Closes an unbound generic type over <see cref="int"/>, and returns any other type unchanged.</summary>
    /// <param name="type">The type from the attribute.</param>
    /// <param name="int32">The <see cref="int"/> type.</param>
    /// <returns>The type to call the operators on.</returns>
    private static INamedTypeSymbol CloseOverInt(INamedTypeSymbol type, ITypeSymbol int32)
    {
        if (!type.IsUnboundGenericType)
        {
            return type;
        }

        var arguments = new ITypeSymbol[type.Arity];
        for (var index = 0; index < arguments.Length; index++)
        {
            arguments[index] = int32;
        }

        return type.OriginalDefinition.Construct(arguments);
    }

    /// <summary>Renders the record type and one table property per source type.</summary>
    /// <param name="overloads">Every matched overload.</param>
    /// <param name="errors">The attribute errors to report as compile errors.</param>
    /// <returns>The generated source.</returns>
    private static string Render(List<ArityOverload> overloads, List<string> errors)
    {
        StringBuilder builder = new();
        _ = builder.AppendLine("// <auto-generated/>").AppendLine("#nullable enable");
        foreach (var error in errors)
        {
            _ = builder.Append("#error ").AppendLine(error);
        }

        _ = builder.AppendLine("""
            namespace ReactiveUI.Primitives.ArityOperators
            {
                /// <summary>An operator overload that combines <see cref="Arity"/> sources into one sequence of their sums.</summary>
                /// <typeparam name="TSource">The source type, over <see cref="int"/>.</typeparam>
                /// <param name="Name">The name shown in test results.</param>
                /// <param name="Arity">The number of sources the overload takes.</param>
                /// <param name="Combine">Combines exactly <see cref="Arity"/> sources, summing the latest value of each.</param>
                public sealed record ArityOperator<TSource>(string Name, int Arity, global::System.Func<TSource[], TSource> Combine)
                {
                    /// <inheritdoc/>
                    public override string ToString() => Name;
                }

                /// <summary>Every arity-based operator overload, grouped by source type.</summary>
                public static class ArityOperatorTable
                {
            """);
        foreach (var table in GroupByTable(overloads))
        {
            RenderTable(builder, table.Value);
        }

        _ = builder.AppendLine("    }").AppendLine("}");
        return builder.ToString();
    }

    /// <summary>Groups the overloads by table, keeping each table's entries ordered by name and arity.</summary>
    /// <param name="overloads">Every matched overload.</param>
    /// <returns>The tables, by property name.</returns>
    private static SortedDictionary<string, List<ArityOverload>> GroupByTable(List<ArityOverload> overloads)
    {
        SortedDictionary<string, List<ArityOverload>> tables = new(StringComparer.Ordinal);
        foreach (var overload in overloads)
        {
            if (!tables.TryGetValue(overload.TableName, out var entries))
            {
                entries = [];
                tables[overload.TableName] = entries;
            }

            entries.Add(overload);
        }

        foreach (var entries in tables.Values)
        {
            entries.Sort(static (left, right) =>
            {
                var byName = string.CompareOrdinal(left.Name.Substring(0, left.Name.LastIndexOf(' ')), right.Name.Substring(0, right.Name.LastIndexOf(' ')));
                return byName != 0 ? byName : left.Arity.CompareTo(right.Arity);
            });
        }

        return tables;
    }

    /// <summary>Renders one table property.</summary>
    /// <param name="builder">Receives the source.</param>
    /// <param name="entries">The table's overloads, in order.</param>
    private static void RenderTable(StringBuilder builder, List<ArityOverload> entries)
    {
        var first = entries[0];
        var described = first.SourceType.Replace("global::", string.Empty).Replace("<", "&lt;").Replace(">", "&gt;");
        _ = builder
            .Append("        /// <summary>Gets every overload over <c>").Append(described).AppendLine("</c>.</summary>")
            .Append("        public static global::System.Collections.Generic.IReadOnlyList<ArityOperator<").Append(first.SourceType).Append(">> ")
            .Append(first.TableName).AppendLine(" { get; } =")
            .Append("            new ArityOperator<").Append(first.SourceType).AppendLine(">[]")
            .AppendLine("            {");
        foreach (var entry in entries)
        {
            _ = builder
                .Append("                new(\"").Append(entry.Name).Append("\", ").Append(entry.Arity)
                .Append(", static sources => ").Append(entry.Combine).AppendLine("),");
        }

        _ = builder.AppendLine("            };").AppendLine();
    }
}
