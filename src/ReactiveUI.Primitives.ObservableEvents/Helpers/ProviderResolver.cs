// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using Microsoft.CodeAnalysis;
using ReactiveUI.Primitives.ObservableEvents.Models;

namespace ReactiveUI.Primitives.ObservableEvents.Helpers;

/// <summary>Chooses which observable implementation the generated code is written against.</summary>
internal static class ProviderResolver
{
    /// <summary>Selects a fully referenced provider, preferring Primitives over System.Reactive.</summary>
    /// <param name="compilation">The consumer compilation.</param>
    /// <returns>
    /// The selected provider, or <see cref="ObservableProvider.None"/> when none is referenced from the assembly that ships it.
    /// </returns>
    internal static ObservableProvider Resolve(Compilation compilation)
    {
        if (HasType(compilation, Constants.LeanSignalMetadataName, Constants.LeanAssemblyName)
            && HasType(compilation, Constants.ScopeMetadataName, Constants.DisposablesAssemblyName)
            && HasType(compilation, Constants.RxVoidMetadataName, Constants.LeanAssemblyName))
        {
            return ObservableProvider.Lean;
        }

        if (HasType(compilation, Constants.ReactiveSignalMetadataName, Constants.ReactiveAssemblyName)
            && HasType(compilation, Constants.ScopeMetadataName, Constants.DisposablesAssemblyName)
            && HasType(compilation, Constants.ReactiveUnitMetadataName, Constants.SystemReactiveAssemblyName))
        {
            return ObservableProvider.Reactive;
        }

        return HasType(compilation, Constants.ReactiveObservableMetadataName, Constants.SystemReactiveAssemblyName)
            && HasType(compilation, Constants.ReactiveDisposableMetadataName, Constants.SystemReactiveAssemblyName)
            && HasType(compilation, Constants.ReactiveUnitMetadataName, Constants.SystemReactiveAssemblyName)
            ? ObservableProvider.SystemReactive
            : ObservableProvider.None;
    }

    /// <summary>Gets the observable factory the provider's generated properties call.</summary>
    /// <param name="provider">The selected provider.</param>
    /// <returns>The fully qualified factory method.</returns>
    internal static string ObservableFactory(ObservableProvider provider) => provider switch
    {
        ObservableProvider.Lean => Constants.LeanSignalCreate,
        ObservableProvider.Reactive => Constants.ReactiveSignalCreate,
        _ => Constants.ObservableCreate,
    };

    /// <summary>Gets the disposable factory the provider's generated unsubscription uses.</summary>
    /// <param name="provider">The selected provider.</param>
    /// <returns>The fully qualified factory method.</returns>
    internal static string DisposableFactory(ObservableProvider provider) =>
        provider == ObservableProvider.SystemReactive ? Constants.DisposableCreate : Constants.ScopeCreate;

    /// <summary>Gets the payload type standing in for a parameterless event delegate.</summary>
    /// <param name="provider">The selected provider.</param>
    /// <returns>The fully qualified void payload type.</returns>
    internal static string VoidPayloadType(ObservableProvider provider) =>
        provider == ObservableProvider.Lean ? Constants.RxVoidType : Constants.ReactiveUnitType;

    /// <summary>Determines whether a named type resolves to exactly one declaration, shipped by the expected assembly.</summary>
    /// <param name="compilation">The consumer compilation.</param>
    /// <param name="metadataName">The required metadata name.</param>
    /// <param name="assemblyName">The assembly that ships the type.</param>
    /// <returns><see langword="true"/> when the only type with that name comes from <paramref name="assemblyName"/>.</returns>
    /// <remarks>
    /// A type of the same name from any other reference is not trusted: the generated code would call into it. Two
    /// matches would also make the generated <c>global::</c> name ambiguous, so they count as missing too.
    /// </remarks>
    private static bool HasType(Compilation compilation, string metadataName, string assemblyName)
    {
        var matches = compilation.GetTypesByMetadataName(metadataName);
        return matches.Length == 1
            && string.Equals(matches[0].ContainingAssembly.Name, assemblyName, StringComparison.Ordinal);
    }
}
