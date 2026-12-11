// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections.Generic;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Microsoft.CodeAnalysis;

namespace ReactiveUI.Primitives.R3Bridge.Generator;

/// <summary>
/// Checks that the R3 and R3Async types a consumer references have every member the generated bridge code uses, so
/// a bridge is only written when it compiles.
/// </summary>
/// <remarks>
/// Any reference can declare types under the R3 names. A type with a missing or different member would make the
/// generated bridge fail to compile and break the consumer's build, so such types are reported and skipped.
/// </remarks>
internal static class R3BridgeShapes
{
    /// <summary>The ReactiveUI.Primitives.Async observable, which the async bridges also need.</summary>
    internal const string PrimitivesAsyncObservableName = "ReactiveUI.Primitives.Async.IObservableAsync`1";

    /// <summary>The library name reported for R3.</summary>
    internal const string R3LibraryName = "R3";

    /// <summary>The library name reported for R3Async.</summary>
    internal const string R3AsyncLibraryName = "R3Async";

    /// <summary>Reported once when types under the R3 or R3Async names lack the members the bridge uses.</summary>
    internal static readonly DiagnosticDescriptor IncompatibleLibrary = new(
        "RXR3001",
        "Bridge skipped for an incompatible library",
        "The {0} bridge was not generated because the referenced {0} types do not have the members it uses",
        "ReactiveUI.Primitives.R3Bridge",
        DiagnosticSeverity.Warning,
        true);

    /// <summary>The R3 names, in the order <see cref="IsR3"/> reads them.</summary>
    private static readonly string[] R3Names = ["R3.Observable`1", "R3.Observer`1", "R3.Result", "R3.Observable"];

    /// <summary>The BCL types the R3 bridge uses, in the order <see cref="IsR3"/> reads them.</summary>
    private static readonly string[] R3SystemNames = ["System.Exception", "System.Func`2", "System.IDisposable"];

    /// <summary>The R3Async names, in the order <see cref="IsR3Async"/> reads them.</summary>
    private static readonly string[] R3AsyncNames = ["R3Async.AsyncObservable`1", "R3Async.AsyncObserver`1", "R3Async.Result"];

    /// <summary>The BCL types the R3Async bridge uses, in the order <see cref="IsR3Async"/> reads them.</summary>
    private static readonly string[] R3AsyncSystemNames =
    [
        "System.Exception",
        "System.Threading.CancellationToken",
        "System.Threading.Tasks.ValueTask",
        "System.Threading.Tasks.ValueTask`1",
        "System.IAsyncDisposable",
    ];

    /// <summary>Checks the R3 types the R3 bridge uses.</summary>
    /// <param name="compilation">The consumer compilation.</param>
    /// <returns>Whether R3 is absent, compatible, or present but incompatible.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static BridgeLibrary CheckR3(Compilation compilation) =>
        Check(compilation, R3Names, R3SystemNames, IsR3);

    /// <summary>Checks the R3Async types the R3Async bridge uses.</summary>
    /// <param name="compilation">The consumer compilation.</param>
    /// <returns>Whether R3Async is absent, compatible, or present but incompatible.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static BridgeLibrary CheckR3Async(Compilation compilation) =>
        Check(compilation, R3AsyncNames, R3AsyncSystemNames, IsR3Async);

    /// <summary>Resolves a library's types and the BCL types its bridge uses, then checks them.</summary>
    /// <param name="compilation">The consumer compilation.</param>
    /// <param name="libraryNames">The library's metadata names.</param>
    /// <param name="systemNames">The BCL metadata names.</param>
    /// <param name="isCompatible">Checks the resolved library and BCL types.</param>
    /// <returns>Whether the library is absent, compatible, or present but incompatible.</returns>
    private static BridgeLibrary Check(
        Compilation compilation,
        string[] libraryNames,
        string[] systemNames,
        Func<INamedTypeSymbol[], INamedTypeSymbol[], bool> isCompatible)
    {
        if (!AnyNamed(compilation, libraryNames))
        {
            return BridgeLibrary.Absent;
        }

        // A name declared twice resolves to null, so an ambiguous library counts as incompatible.
        var compatible = TryResolve(compilation, libraryNames, out var library)
            && TryResolve(compilation, systemNames, out var system)
            && isCompatible(library, system);
        return compatible ? BridgeLibrary.Compatible : BridgeLibrary.Incompatible;
    }

    /// <summary>Checks the R3 types against the members the R3 bridge uses.</summary>
    /// <param name="library">The observable, observer, result and factory types.</param>
    /// <param name="system">The exception, <c>Func&lt;T, TResult&gt;</c> and disposable types.</param>
    /// <returns><see langword="true"/> when every member exists.</returns>
    private static bool IsR3(INamedTypeSymbol[] library, INamedTypeSymbol[] system)
    {
        var (observable, observer, result, factory) = (library[0], library[1], library[2], library[3]);
        var (exception, function, disposable) = (system[0], system[1], system[2]);
        if (!IsPublicClass(observable) || !IsInheritable(observer) || !IsResult(result, exception))
        {
            return false;
        }

        return HasMethod(observable, "Subscribe", isStatic: false, disposable, [observer.Construct(observable.TypeParameters[0])])
            && IsR3Observer(observer, result, exception)
            && HasFactory(factory, observable, observer, function, disposable);
    }

    /// <summary>Checks the R3 observer the generated witnesses derive from and call.</summary>
    /// <param name="observer">The generic observer.</param>
    /// <param name="result">The result type.</param>
    /// <param name="exception">The exception type.</param>
    /// <returns><see langword="true"/> when every member exists.</returns>
    private static bool IsR3Observer(INamedTypeSymbol observer, INamedTypeSymbol result, INamedTypeSymbol exception)
    {
        var value = observer.TypeParameters[0];
        return HasOnlyAbstract(observer, ["OnNextCore", "OnErrorResumeCore", "OnCompletedCore"])
            && HasOverridable(observer, "OnNextCore", null, [value])
            && HasOverridable(observer, "OnErrorResumeCore", null, [exception])
            && HasOverridable(observer, "OnCompletedCore", null, [result])
            && HasMethod(observer, "OnNext", isStatic: false, null, [value])
            && HasMethod(observer, "OnErrorResume", isStatic: false, null, [exception])
            && HasMethod(observer, "OnCompleted", isStatic: false, null, [result]);
    }

    /// <summary>Checks the R3Async types against the members the R3Async bridge uses.</summary>
    /// <param name="library">The observable, observer and result types.</param>
    /// <param name="system">The exception, cancellation token, value task and async disposable types.</param>
    /// <returns><see langword="true"/> when every member exists.</returns>
    private static bool IsR3Async(INamedTypeSymbol[] library, INamedTypeSymbol[] system)
    {
        var (observable, observer, result) = (library[0], library[1], library[2]);
        var (exception, token, valueTask) = (system[0], system[1], system[2]);
        if (!IsInheritable(observable) || !IsInheritable(observer) || !IsResult(result, exception))
        {
            return false;
        }

        var subscription = system[3].Construct(system[4]);
        var subscriber = observer.Construct(observable.TypeParameters[0]);
        return HasOnlyAbstract(observable, ["SubscribeAsyncCore"])
            && HasOverridable(observable, "SubscribeAsyncCore", subscription, [subscriber, token])
            && HasMethod(observable, "SubscribeAsync", isStatic: false, subscription, [subscriber, token])
            && IsR3AsyncObserver(observer, result, [exception, token, valueTask]);
    }

    /// <summary>Checks the R3Async observer the generated adapters derive from and call.</summary>
    /// <param name="observer">The generic observer.</param>
    /// <param name="result">The result type.</param>
    /// <param name="system">The exception, cancellation token and value task types.</param>
    /// <returns><see langword="true"/> when every member exists.</returns>
    private static bool IsR3AsyncObserver(INamedTypeSymbol observer, INamedTypeSymbol result, INamedTypeSymbol[] system)
    {
        var (exception, token, valueTask) = (system[0], system[1], system[2]);
        var value = observer.TypeParameters[0];
        return HasOnlyAbstract(observer, ["OnNextAsyncCore", "OnErrorResumeAsyncCore", "OnCompletedAsyncCore"])
            && HasOverridable(observer, "OnNextAsyncCore", valueTask, [value, token])
            && HasOverridable(observer, "OnErrorResumeAsyncCore", valueTask, [exception, token])
            && HasOverridable(observer, "OnCompletedAsyncCore", valueTask, [result])
            && HasMethod(observer, "OnNextAsync", isStatic: false, valueTask, [value, token])
            && HasMethod(observer, "OnErrorResumeAsync", isStatic: false, valueTask, [exception, token])
            && HasMethod(observer, "OnCompletedAsync", isStatic: false, valueTask, [result])
            && HasMethod(observer, "DisposeAsync", isStatic: false, valueTask, []);
    }

    /// <summary>Resolves every metadata name to exactly one type.</summary>
    /// <param name="compilation">The consumer compilation.</param>
    /// <param name="metadataNames">The metadata names.</param>
    /// <param name="types">The resolved types, in the same order.</param>
    /// <returns><see langword="false"/> when a name is missing or declared more than once.</returns>
    private static bool TryResolve(Compilation compilation, string[] metadataNames, out INamedTypeSymbol[] types)
    {
        types = new INamedTypeSymbol[metadataNames.Length];
        for (var i = 0; i < metadataNames.Length; i++)
        {
            if (compilation.GetTypeByMetadataName(metadataNames[i]) is not { } type)
            {
                return false;
            }

            types[i] = type;
        }

        return true;
    }

    /// <summary>Checks whether any type carries one of the names, including names that resolve to more than one type.</summary>
    /// <param name="compilation">The consumer compilation.</param>
    /// <param name="metadataNames">The metadata names.</param>
    /// <returns><see langword="true"/> when at least one type carries one of the names.</returns>
    private static bool AnyNamed(Compilation compilation, string[] metadataNames)
    {
        foreach (var metadataName in metadataNames)
        {
            if (!compilation.GetTypesByMetadataName(metadataName).IsEmpty)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Checks whether a type is a public class.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when the type is a public class.</returns>
    /// <remarks>The metadata name already fixes the number of type parameters.</remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsPublicClass(INamedTypeSymbol type) =>
        type.TypeKind == TypeKind.Class && type.DeclaredAccessibility == Accessibility.Public;

    /// <summary>Checks whether generated code can derive from a public class.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when the type is unsealed and has a parameterless constructor a derived class can call.</returns>
    /// <remarks>A static class has no instance constructor, so the constructor search rules it out too.</remarks>
    private static bool IsInheritable(INamedTypeSymbol type)
    {
        if (!IsPublicClass(type) || type.IsSealed)
        {
            return false;
        }

        foreach (var constructor in type.InstanceConstructors)
        {
            if (constructor.Parameters.IsEmpty
                && constructor.DeclaredAccessibility is Accessibility.Public or Accessibility.Protected or Accessibility.ProtectedOrInternal)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Checks the result type's success value, failure factory and failure details.</summary>
    /// <param name="result">The result type.</param>
    /// <param name="exception">The exception type.</param>
    /// <returns><see langword="true"/> when the result type has every member the bridge uses.</returns>
    /// <remarks>Public members of the observer take the result, so the result type itself is public whenever they compile.</remarks>
    private static bool IsResult(INamedTypeSymbol result, INamedTypeSymbol exception) =>
        HasValue(result, "Success", isStatic: true, result)
        && HasMethod(result, "Failure", isStatic: true, result, [exception])
        && HasValue(result, "IsFailure", isStatic: false, null)
        && HasValue(result, nameof(Exception), isStatic: false, exception);

    /// <summary>Checks for a public readable property or field.</summary>
    /// <param name="type">The declaring type.</param>
    /// <param name="name">The member name.</param>
    /// <param name="isStatic">Whether the member is static.</param>
    /// <param name="valueType">The member type, or <see langword="null"/> for <see cref="bool"/>.</param>
    /// <returns><see langword="true"/> when the member exists.</returns>
    private static bool HasValue(INamedTypeSymbol type, string name, bool isStatic, INamedTypeSymbol? valueType)
    {
        foreach (var member in type.GetMembers(name))
        {
            if (member.DeclaredAccessibility == Accessibility.Public
                && member.IsStatic == isStatic
                && ReadableType(member) is { } memberType
                && IsType(memberType, valueType))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Gets the type a member yields when read.</summary>
    /// <param name="member">The member.</param>
    /// <returns>The type of a readable property or a field, or <see langword="null"/>.</returns>
    private static ITypeSymbol? ReadableType(ISymbol member) => member switch
    {
        IPropertySymbol { GetMethod: not null } property => property.Type,
        IFieldSymbol field => field.Type,
        _ => null,
    };

    /// <summary>Checks for a public method with an exact signature.</summary>
    /// <param name="type">The declaring type.</param>
    /// <param name="name">The method name.</param>
    /// <param name="isStatic">Whether the method is static.</param>
    /// <param name="returnType">The return type, or <see langword="null"/> for <see langword="void"/>.</param>
    /// <param name="parameters">The parameter types.</param>
    /// <returns><see langword="true"/> when the method exists.</returns>
    private static bool HasMethod(
        INamedTypeSymbol type,
        string name,
        bool isStatic,
        ITypeSymbol? returnType,
        ITypeSymbol[] parameters)
    {
        foreach (var method in type.GetMembers(name).OfType<IMethodSymbol>())
        {
            if (method.DeclaredAccessibility == Accessibility.Public
                && method.IsStatic == isStatic
                && Matches(method, returnType, parameters))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Checks for a protected method the generated code can override with <c>protected override</c>.</summary>
    /// <param name="type">The declaring type.</param>
    /// <param name="name">The method name.</param>
    /// <param name="returnType">The return type, or <see langword="null"/> for <see langword="void"/>.</param>
    /// <param name="parameters">The parameter types.</param>
    /// <returns><see langword="true"/> when the method exists and can be overridden.</returns>
    /// <remarks>An override keeps the access of the member it overrides, so a public or protected internal member does not fit.</remarks>
    private static bool HasOverridable(INamedTypeSymbol type, string name, ITypeSymbol? returnType, ITypeSymbol[] parameters)
    {
        foreach (var method in type.GetMembers(name).OfType<IMethodSymbol>())
        {
            if ((method.IsAbstract || method.IsVirtual || method.IsOverride)
                && !method.IsSealed
                && method.DeclaredAccessibility == Accessibility.Protected
                && Matches(method, returnType, parameters))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Checks that a derived class only has to override the named members: every other abstract member on the type or
    /// its base types is already overridden.
    /// </summary>
    /// <param name="type">The type the generated code derives from.</param>
    /// <param name="allowed">The abstract members the type declares and the generated code overrides.</param>
    /// <returns><see langword="true"/> when no other abstract member is left.</returns>
    private static bool HasOnlyAbstract(INamedTypeSymbol type, string[] allowed)
    {
        HashSet<ISymbol> overridden = [with(SymbolEqualityComparer.Default)];
        for (var current = type; current is not null; current = current.BaseType)
        {
            foreach (var member in current.GetMembers())
            {
                if (Overridden(member) is { } baseMember)
                {
                    _ = overridden.Add(baseMember.OriginalDefinition);
                }

                if (member.IsAbstract && !overridden.Contains(member.OriginalDefinition) && !IsAllowed(member, type, allowed))
                {
                    return false;
                }
            }
        }

        return true;
    }

    /// <summary>Checks whether an abstract member is one the generated code overrides.</summary>
    /// <param name="member">The abstract member.</param>
    /// <param name="type">The type the generated code derives from.</param>
    /// <param name="allowed">The abstract members the type declares and the generated code overrides.</param>
    /// <returns><see langword="true"/> when the type itself declares the member under an allowed name.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsAllowed(ISymbol member, INamedTypeSymbol type, string[] allowed) =>
        SymbolEqualityComparer.Default.Equals(member.ContainingType, type) && Array.IndexOf(allowed, member.Name) >= 0;

    /// <summary>Checks for the public static <c>Create&lt;T&gt;</c> factory that takes a subscribe callback.</summary>
    /// <param name="factory">The factory host.</param>
    /// <param name="observable">The generic observable.</param>
    /// <param name="observer">The generic observer.</param>
    /// <param name="function">The <c>Func&lt;T, TResult&gt;</c> definition.</param>
    /// <param name="disposable">The disposable type.</param>
    /// <returns><see langword="true"/> when the factory binds with one subscribe argument.</returns>
    private static bool HasFactory(
        INamedTypeSymbol factory,
        INamedTypeSymbol observable,
        INamedTypeSymbol observer,
        INamedTypeSymbol function,
        ITypeSymbol disposable)
    {
        if (factory.DeclaredAccessibility != Accessibility.Public)
        {
            return false;
        }

        foreach (var method in factory.GetMembers("Create").OfType<IMethodSymbol>())
        {
            if (method.DeclaredAccessibility == Accessibility.Public
                && method.IsStatic
                && method.Arity == 1
                && !method.Parameters.IsEmpty
                && TakesSubscribeCallback(method, observable, observer, function, disposable))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Checks whether a generic factory returns the observable and binds with only a subscribe callback.</summary>
    /// <param name="method">The factory method, with one type parameter and at least one parameter.</param>
    /// <param name="observable">The generic observable.</param>
    /// <param name="observer">The generic observer.</param>
    /// <param name="function">The <c>Func&lt;T, TResult&gt;</c> definition.</param>
    /// <param name="disposable">The disposable type.</param>
    /// <returns><see langword="true"/> when the factory matches.</returns>
    private static bool TakesSubscribeCallback(
        IMethodSymbol method,
        INamedTypeSymbol observable,
        INamedTypeSymbol observer,
        INamedTypeSymbol function,
        ITypeSymbol disposable)
    {
        var value = method.TypeParameters[0];
        var subscribe = function.Construct(observer.Construct(value), disposable);
        return IsType(method.ReturnType, observable.Construct(value))
            && method.Parameters[0].RefKind == RefKind.None
            && IsType(method.Parameters[0].Type, subscribe)
            && AreOptional(method.Parameters);
    }

    /// <summary>Checks whether every parameter after the first has a default value.</summary>
    /// <param name="parameters">The parameters.</param>
    /// <returns><see langword="true"/> when a call with one argument binds.</returns>
    private static bool AreOptional(ImmutableArray<IParameterSymbol> parameters)
    {
        for (var i = 1; i < parameters.Length; i++)
        {
            if (!parameters[i].IsOptional)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Checks a non-generic method's return and parameter types.</summary>
    /// <param name="method">The method.</param>
    /// <param name="returnType">The return type, or <see langword="null"/> for <see langword="void"/>.</param>
    /// <param name="parameters">The parameter types.</param>
    /// <returns><see langword="true"/> when the signature matches exactly.</returns>
    private static bool Matches(IMethodSymbol method, ITypeSymbol? returnType, ITypeSymbol[] parameters)
    {
        if (method.Arity != 0 || method.Parameters.Length != parameters.Length || !Returns(method, returnType))
        {
            return false;
        }

        for (var i = 0; i < parameters.Length; i++)
        {
            if (method.Parameters[i].RefKind != RefKind.None || !IsType(method.Parameters[i].Type, parameters[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Checks a method's return type.</summary>
    /// <param name="method">The method.</param>
    /// <param name="returnType">The return type, or <see langword="null"/> for <see langword="void"/>.</param>
    /// <returns><see langword="true"/> when the method returns that type.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool Returns(IMethodSymbol method, ITypeSymbol? returnType) =>
        returnType is null ? method.ReturnsVoid : SymbolEqualityComparer.Default.Equals(method.ReturnType, returnType);

    /// <summary>Gets the base member a member overrides.</summary>
    /// <param name="member">The member.</param>
    /// <returns>The overridden member, or <see langword="null"/>.</returns>
    private static ISymbol? Overridden(ISymbol member) => member switch
    {
        IMethodSymbol method => method.OverriddenMethod,
        IPropertySymbol property => property.OverriddenProperty,
        IEventSymbol @event => @event.OverriddenEvent,
        _ => null,
    };

    /// <summary>Compares two types, ignoring nullable annotations; a missing expected type means <see cref="bool"/>.</summary>
    /// <param name="actual">The declared type.</param>
    /// <param name="expected">The expected type, or <see langword="null"/> for <see cref="bool"/>.</param>
    /// <returns><see langword="true"/> when the types match.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsType(ITypeSymbol actual, ITypeSymbol? expected) =>
        expected is null
            ? actual.SpecialType == SpecialType.System_Boolean
            : SymbolEqualityComparer.Default.Equals(actual, expected);
}
