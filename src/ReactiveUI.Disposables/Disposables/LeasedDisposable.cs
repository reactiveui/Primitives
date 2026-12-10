// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Disposables;

/// <summary>Disposes a resource once this owner is disposed and every lease taken from it has been released.</summary>
/// <remarks>
/// Use it when several consumers share one resource: each takes a lease, and the resource lives until the owner and
/// all leases are done with it.
/// </remarks>
[System.Diagnostics.DebuggerDisplay("LeasedDisposable: ActiveLeases = {ActiveLeases}, IsDisposed = {IsDisposed}")]
public sealed class LeasedDisposable : IsDisposed
{
    /// <summary>Guards the lease count and the owner's disposed flag.</summary>
    private readonly Lock _gate = new();

    /// <summary>Whether taking a lease after the owner is disposed throws instead of returning an empty lease.</summary>
    private readonly bool _throwWhenDisposed;

    /// <summary>The shared resource, or <see langword="null"/> once it has been disposed.</summary>
    private IDisposable? _resource;

    /// <summary>The leases taken and not yet released.</summary>
    private int _leases;

    /// <summary>Whether the owner has been disposed.</summary>
    private bool _ownerDisposed;

    /// <summary>Initializes a new instance of the <see cref="LeasedDisposable"/> class.</summary>
    /// <param name="resource">The resource to dispose once the owner and every lease are released.</param>
    /// <exception cref="ArgumentNullException"><paramref name="resource"/> is <see langword="null"/>.</exception>
    public LeasedDisposable(IDisposable resource)
        : this(resource, throwWhenDisposed: false)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="LeasedDisposable"/> class.</summary>
    /// <param name="resource">The resource to dispose once the owner and every lease are released.</param>
    /// <param name="throwWhenDisposed">
    /// Whether <see cref="Lease"/> throws once the owner is disposed; otherwise it returns a lease that does nothing.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="resource"/> is <see langword="null"/>.</exception>
    public LeasedDisposable(IDisposable resource, bool throwWhenDisposed)
    {
        _resource = resource ?? throw new ArgumentNullException(nameof(resource));
        _throwWhenDisposed = throwWhenDisposed;
    }

    /// <summary>Gets a value indicating whether the shared resource has been disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _resource) is null;

    /// <summary>Gets the number of leases taken and not yet released.</summary>
    public int ActiveLeases
    {
        get
        {
            lock (_gate)
            {
                return _leases;
            }
        }
    }

    /// <summary>Takes a lease that keeps the resource alive until it is disposed.</summary>
    /// <returns>The lease; disposing it more than once releases it once.</returns>
    /// <exception cref="ObjectDisposedException">The owner is disposed and the instance was created to throw.</exception>
    public IDisposable Lease()
    {
        lock (_gate)
        {
            if (!_ownerDisposed)
            {
                _leases++;
                return new LeaseHandle(this);
            }
        }

        return _throwWhenDisposed ? throw new ObjectDisposedException(nameof(LeasedDisposable)) : EmptyDisposable.Instance;
    }

    /// <summary>Disposes the owner; the resource is disposed now if no lease is held, otherwise when the last is released.</summary>
    public void Dispose()
    {
        lock (_gate)
        {
            if (_ownerDisposed)
            {
                return;
            }

            _ownerDisposed = true;
            if (_leases != 0)
            {
                return;
            }
        }

        DisposeResource();
    }

    /// <summary>Releases one lease and disposes the resource when it was the last one after the owner was disposed.</summary>
    private void Release()
    {
        lock (_gate)
        {
            _leases--;
            if (_leases != 0 || !_ownerDisposed)
            {
                return;
            }
        }

        DisposeResource();
    }

    /// <summary>Disposes the shared resource.</summary>
    /// <remarks>
    /// Runs exactly once: from <see cref="Dispose"/> when no lease is held, or from the release of the last lease after
    /// the owner was disposed. Both decisions are made under the gate, so the resource is never null here.
    /// </remarks>
    private void DisposeResource()
    {
        var resource = _resource!;
        Volatile.Write(ref _resource, null);
        resource.Dispose();
    }

    /// <summary>One lease on the shared resource.</summary>
    /// <param name="owner">The owner whose count this lease holds.</param>
    private sealed class LeaseHandle(LeasedDisposable owner) : IDisposable
    {
        /// <summary>Released latch; 0 while held, 1 once released.</summary>
        private int _released;

        /// <inheritdoc/>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _released, 1) != 0)
            {
                return;
            }

            owner.Release();
        }
    }
}
