// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests the leased resource lifetime.</summary>
public class LeasedDisposableTests
{
    /// <summary>The most leases a generated run takes.</summary>
    private const int MaxLeases = 8;

    /// <summary>A null resource is rejected.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ConstructorRejectsANullResource()
    {
        await Assert.That(static () => new LeasedDisposable(null!)).ThrowsExactly<ArgumentNullException>();
        await Assert.That(static () => new LeasedDisposable(null!, throwWhenDisposed: true)).ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>Without leases, disposing the owner disposes the resource once.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OwnerDisposalWithoutLeasesDisposesTheResourceOnce()
    {
        CountingDisposable resource = new();
        LeasedDisposable owner = new(resource);

        owner.Dispose();
        owner.Dispose();

        await Assert.That(resource.DisposeCount).IsEqualTo(1);
        await Assert.That(owner.IsDisposed).IsTrue();
    }

    /// <summary>A held lease keeps the resource alive after the owner is disposed, and releasing it twice counts once.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task HeldLeaseKeepsTheResourceUntilReleased()
    {
        CountingDisposable resource = new();
        LeasedDisposable owner = new(resource);
        var first = owner.Lease();
        var second = owner.Lease();

        owner.Dispose();
        first.Dispose();
        first.Dispose();
        await Assert.That(resource.DisposeCount).IsEqualTo(0);
        await Assert.That(owner.ActiveLeases).IsEqualTo(1);

        second.Dispose();
        await Assert.That(resource.DisposeCount).IsEqualTo(1);
        await Assert.That(owner.IsDisposed).IsTrue();
    }

    /// <summary>Releasing every lease before the owner is disposed leaves the resource alive.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ReleasingLeasesBeforeTheOwnerKeepsTheResource()
    {
        CountingDisposable resource = new();
        LeasedDisposable owner = new(resource);

        owner.Lease().Dispose();

        await Assert.That(resource.DisposeCount).IsEqualTo(0);
        await Assert.That(owner.IsDisposed).IsFalse();
    }

    /// <summary>After the owner is disposed, a lease is empty, or throws when the instance was created to throw.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task LeaseAfterOwnerDisposalIsEmptyOrThrows()
    {
        LeasedDisposable quiet = new(new CountingDisposable());
        LeasedDisposable strict = new(new CountingDisposable(), throwWhenDisposed: true);
        quiet.Dispose();
        strict.Dispose();

        await Assert.That(quiet.Lease()).IsSameReferenceAs(EmptyDisposable.Instance);
        await Assert.That(() => strict.Lease()).ThrowsExactly<ObjectDisposedException>();
    }

    /// <summary>
    /// For any order of lease, release and owner disposal, the resource is disposed exactly when the owner and every
    /// lease are done, and never more than once.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ResourceIsDisposedOnceWhenOwnerAndAllLeasesAreDone() =>
        await Assert.That(static () => Gen.Int[0, MaxLeases].SelectMany(static leases =>
                Gen.Shuffle(Enumerable.Range(0, leases + 1).ToArray()))
            .Sample(static order =>
            {
                CountingDisposable resource = new();
                LeasedDisposable owner = new(resource);
                var leases = Enumerable.Range(1, order.Length - 1).Select(_ => owner.Lease()).ToArray();
                var done = 0;
                foreach (var step in order)
                {
                    if (step == 0)
                    {
                        owner.Dispose();
                    }
                    else
                    {
                        leases[step - 1].Dispose();
                    }

                    done++;
                    if (resource.DisposeCount != (done == order.Length ? 1 : 0))
                    {
                        return false;
                    }
                }

                return owner.IsDisposed && owner.ActiveLeases == 0;
            })).ThrowsNothing();
}
