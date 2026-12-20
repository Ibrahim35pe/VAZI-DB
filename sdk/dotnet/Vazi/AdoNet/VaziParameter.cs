// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Collections;
using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Data.Common;

namespace Vazi.AdoNet;

/// <summary>
/// Input-only ADO.NET parameter. Binding is positional: parameters
/// bind in collection order to the ? / $n placeholders in the SQL,
/// except a parameter named "$n" (e.g. "$2") which pins itself to
/// position n. Other names ("@id", "id", "?") are labels only — the
/// SQL text is sent to the server unchanged, never rewritten.
/// Setting Direction to anything but Input throws
/// NotSupportedException (VZP/1 has no output/return parameters).
/// DbType is inferred from Value until set explicitly; an explicit
/// DbType coerces the value (including parsing strings, e.g.
/// DbType.Guid with a string value). See README mapping table.
/// </summary>
public sealed class VaziParameter : DbParameter
{
    private DbType _dbType = DbType.Object;
    private bool _dbTypeExplicit;
    private object? _value;
    private string _parameterName = string.Empty;
    private string _sourceColumn = string.Empty;

    public VaziParameter()
    {
    }

    public VaziParameter(string parameterName, object? value)
    {
        ParameterName = parameterName;
        Value = value;
    }

    public override DbType DbType
    {
        get => _dbType;
        set
        {
            _dbType = value;
            _dbTypeExplicit = true;
        }
    }

    public override ParameterDirection Direction
    {
        get => ParameterDirection.Input;
        set
        {
            if (value != ParameterDirection.Input)
            {
                throw new NotSupportedException(
                    $"Vazi parameters are input-only; Direction={value} is "
                    + "not supported (VZP/1 has no output/return parameters).");
            }
        }
    }

    public override bool IsNullable { get; set; } = true;

    [AllowNull]
    public override string ParameterName
    {
        get => _parameterName;
        set => _parameterName = value ?? string.Empty;
    }

    /// <summary>Stored for ADO.NET compatibility; not sent to the server.</summary>
    public override int Size { get; set; }

    [AllowNull]
    public override string SourceColumn
    {
        get => _sourceColumn;
        set => _sourceColumn = value ?? string.Empty;
    }

    public override bool SourceColumnNullMapping { get; set; }

    public override object? Value
    {
        get => _value;
        set
        {
            _value = value;
            if (!_dbTypeExplicit)
            {
                _dbType = ValueConversion.InferDbType(value);
            }
        }
    }

    public override void ResetDbType()
    {
        _dbTypeExplicit = false;
        _dbType = ValueConversion.InferDbType(_value);
    }
}

/// <summary>Ordered collection of <see cref="VaziParameter"/>.</summary>
public sealed class VaziParameterCollection : DbParameterCollection
{
    private readonly List<VaziParameter> _items = new();

    internal IReadOnlyList<VaziParameter> Items => _items;

    public override int Count => _items.Count;

    public override object SyncRoot => ((ICollection)_items).SyncRoot;

    public new VaziParameter this[int index] => _items[index];

    public new VaziParameter this[string parameterName]
        => _items[IndexOfChecked(parameterName)];

    private static VaziParameter Require(object? value)
    {
        return value as VaziParameter
            ?? throw new ArgumentException(
                "Only VaziParameter can be added to a "
                + "VaziParameterCollection (got "
                + $"{value?.GetType().Name ?? "null"}).",
                nameof(value));
    }

    private int IndexOfChecked(string parameterName)
    {
        int index = IndexOf(parameterName);
        if (index < 0)
        {
            throw new ArgumentException(
                $"Parameter '{parameterName}' not found in the collection.",
                nameof(parameterName));
        }
        return index;
    }

    public VaziParameter Add(VaziParameter value)
    {
        ArgumentNullException.ThrowIfNull(value);
        _items.Add(value);
        return value;
    }

    public VaziParameter AddWithValue(string parameterName, object? value)
    {
        return Add(new VaziParameter(parameterName, value));
    }

    public override int Add(object value)
    {
        _items.Add(Require(value));
        return _items.Count - 1;
    }

    public override void AddRange(Array values)
    {
        ArgumentNullException.ThrowIfNull(values);
        foreach (object? value in values)
        {
            _items.Add(Require(value));
        }
    }

    public override void Clear() => _items.Clear();

    public override bool Contains(object value)
    {
        return value is VaziParameter parameter && _items.Contains(parameter);
    }

    /// <summary>Exact name match, case-insensitive.</summary>
    public override bool Contains(string value) => IndexOf(value) >= 0;

    public override void CopyTo(Array array, int index)
    {
        ((ICollection)_items).CopyTo(array, index);
    }

    public override IEnumerator GetEnumerator() => _items.GetEnumerator();

    protected override DbParameter GetParameter(int index) => _items[index];

    protected override DbParameter GetParameter(string parameterName)
    {
        return _items[IndexOfChecked(parameterName)];
    }

    public override int IndexOf(object value)
    {
        return value is VaziParameter parameter
            ? _items.IndexOf(parameter)
            : -1;
    }

    /// <summary>Exact name match, case-insensitive; -1 if absent.</summary>
    public override int IndexOf(string parameterName)
    {
        for (int i = 0; i < _items.Count; i++)
        {
            if (string.Equals(
                    _items[i].ParameterName, parameterName,
                    StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }
        return -1;
    }

    public override void Insert(int index, object value)
    {
        _items.Insert(index, Require(value));
    }

    public override void Remove(object value)
    {
        if (value is VaziParameter parameter)
        {
            _items.Remove(parameter);
        }
    }

    public override void RemoveAt(int index) => _items.RemoveAt(index);

    public override void RemoveAt(string parameterName)
    {
        _items.RemoveAt(IndexOfChecked(parameterName));
    }

    protected override void SetParameter(int index, DbParameter value)
    {
        _items[index] = Require(value);
    }

    protected override void SetParameter(string parameterName, DbParameter value)
    {
        _items[IndexOfChecked(parameterName)] = Require(value);
    }
}
