// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.ArityOperators.Generator;

/// <summary>One operator overload that combines several sources, as a table entry.</summary>
internal sealed class ArityOverload
{
    /// <summary>Initializes a new instance of the <see cref="ArityOverload"/> class.</summary>
    /// <param name="sourceType">The fully qualified source type, closed over <see cref="int"/>.</param>
    /// <param name="tableName">The table property the entry goes in.</param>
    /// <param name="name">The name shown in test results.</param>
    /// <param name="arity">The number of sources the overload takes.</param>
    /// <param name="combine">The C# expression that combines <c>sources</c> into one sequence of sums.</param>
    public ArityOverload(string sourceType, string tableName, string name, int arity, string combine)
    {
        SourceType = sourceType;
        TableName = tableName;
        Name = name;
        Arity = arity;
        Combine = combine;
    }

    /// <summary>Gets the fully qualified source type, closed over <see cref="int"/>.</summary>
    public string SourceType { get; }

    /// <summary>Gets the table property the entry goes in.</summary>
    public string TableName { get; }

    /// <summary>Gets the name shown in test results.</summary>
    public string Name { get; }

    /// <summary>Gets the number of sources the overload takes.</summary>
    public int Arity { get; }

    /// <summary>Gets the C# expression that combines <c>sources</c> into one sequence of sums.</summary>
    public string Combine { get; }
}
