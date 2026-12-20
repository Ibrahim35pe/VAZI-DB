// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Collections;
using System.Data;
using System.Data.Common;
using System.Data.SqlTypes;

namespace Vazi.AdoNet;

/// <summary>
/// Forward-only reader over a fully buffered result (the VZP/1 client
/// buffers all rows before returning; there is no streaming reader).
/// One result set only: NextResult() is always false.
///
/// GetValue returns the typed wire value: bool/short/int/long/ulong/
/// double/decimal/string/byte[]/Guid/DateOnly/TimeOnly/
/// DateTimeOffset, or the semantic records Money/Json/Email/Phone/
/// Percentage/GeoPoint; SQL NULL is DBNull.Value. Typed getters
/// convert with System.Convert semantics and throw loudly on
/// overflow (e.g. GetInt64 on a UInt64 above Int64.MaxValue — use
/// GetValue or GetDecimal) and on NULL (SqlNullValueException).
/// GetDecimal/GetDouble/GetString refuse Money (minor units +
/// currency have no fixed scale) — use GetValue for Money.
/// Column metadata (names, field types) stays available after Close;
/// row access after Close throws InvalidOperationException.
/// </summary>
public sealed class VaziDataReader : DbDataReader
{
    private readonly QueryResult _result;
    private readonly VaziConnection? _closeConnection;
    private readonly Type?[] _fieldTypes;
    private readonly bool[] _fieldTypeComputed;
    private int _index = -1;
    private bool _closed;

    internal VaziDataReader(
        QueryResult result, VaziConnection? closeConnection = null)
    {
        _result = result;
        _closeConnection = closeConnection;
        _fieldTypes = new Type?[result.Columns.Count];
        _fieldTypeComputed = new bool[result.Columns.Count];
    }

    public override int Depth => 0;

    public override int FieldCount => _result.Columns.Count;

    public override bool HasRows => _result.Rows.Count > 0;

    public override bool IsClosed => _closed;

    /// <summary>
    /// -1 when the result has columns (a result set); otherwise the
    /// server-reported rows affected, clamped to Int32.MaxValue.
    /// </summary>
    public override int RecordsAffected
    {
        get => _result.Columns.Count > 0
            ? -1
            : (int)Math.Min(_result.RowsAffected, (ulong)int.MaxValue);
    }

    public override object this[int ordinal] => GetValue(ordinal);

    public override object this[string name] => GetValue(GetOrdinal(name));

    public override bool Read()
    {
        if (_closed)
        {
            return false;
        }
        if (_index + 1 >= _result.Rows.Count)
        {
            _index = _result.Rows.Count;
            return false;
        }
        _index++;
        return true;
    }

    /// <summary>Always false: one result set per command.</summary>
    public override bool NextResult() => false;

    public override void Close()
    {
        if (_closed)
        {
            return;
        }
        _closed = true;
        _closeConnection?.Close();
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            Close();
        }
        base.Dispose(disposing);
    }

    public override IEnumerator GetEnumerator()
    {
        return new DbEnumerator(this, false);
    }

    private void CheckOrdinal(int ordinal)
    {
        if ((uint)ordinal >= (uint)FieldCount)
        {
            throw new IndexOutOfRangeException(
                $"Ordinal {ordinal} is out of range "
                + $"(FieldCount={FieldCount}).");
        }
    }

    private object? CurrentValue(int ordinal)
    {
        CheckOrdinal(ordinal);
        if (_closed)
        {
            throw new InvalidOperationException("Reader is closed.");
        }
        if (_index < 0 || _index >= _result.Rows.Count)
        {
            throw new InvalidOperationException(
                "No current row: call Read() and check it returns true "
                + "before reading values.");
        }
        IReadOnlyList<object?> row = _result.Rows[_index];
        return ordinal < row.Count ? row[ordinal] : null;
    }

    private object RequireValue(int ordinal)
    {
        return CurrentValue(ordinal)
            ?? throw new SqlNullValueException(
                $"Column '{GetName(ordinal)}' is NULL; check IsDBNull "
                + "before using a typed getter.");
    }

    public override string GetName(int ordinal)
    {
        CheckOrdinal(ordinal);
        return _result.Columns[ordinal];
    }

    /// <summary>Exact match first, then case-insensitive.</summary>
    public override int GetOrdinal(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        for (int i = 0; i < _result.Columns.Count; i++)
        {
            if (string.Equals(
                    _result.Columns[i], name, StringComparison.Ordinal))
            {
                return i;
            }
        }
        for (int i = 0; i < _result.Columns.Count; i++)
        {
            if (string.Equals(
                    _result.Columns[i], name,
                    StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }
        throw new IndexOutOfRangeException($"Column '{name}' not found.");
    }

    /// <summary>
    /// CLR type of the first non-NULL value in the column (the wire
    /// protocol carries values, not column type metadata). typeof(object)
    /// when the column is empty or all NULL.
    /// </summary>
    public override Type GetFieldType(int ordinal)
    {
        CheckOrdinal(ordinal);
        if (!_fieldTypeComputed[ordinal])
        {
            _fieldTypeComputed[ordinal] = true;
            foreach (IReadOnlyList<object?> row in _result.Rows)
            {
                if (ordinal < row.Count && row[ordinal] is not null)
                {
                    _fieldTypes[ordinal] = row[ordinal]!.GetType();
                    break;
                }
            }
        }
        return _fieldTypes[ordinal] ?? typeof(object);
    }

    /// <summary>Provider type name for the inferred field type.</summary>
    public override string GetDataTypeName(int ordinal)
    {
        Type type = GetFieldType(ordinal);
        if (type == typeof(bool)) return "BOOLEAN";
        if (type == typeof(short)) return "SMALLINT";
        if (type == typeof(int)) return "INTEGER";
        if (type == typeof(long)) return "BIGINT";
        if (type == typeof(ulong)) return "UBIGINT";
        if (type == typeof(double)) return "DOUBLE";
        if (type == typeof(decimal)) return "DECIMAL";
        if (type == typeof(string)) return "TEXT";
        if (type == typeof(byte[])) return "BLOB";
        if (type == typeof(Guid)) return "UUID";
        if (type == typeof(Json)) return "JSON";
        if (type == typeof(DateOnly)) return "DATE";
        if (type == typeof(TimeOnly)) return "TIME";
        if (type == typeof(DateTimeOffset)) return "TIMESTAMP";
        if (type == typeof(Money)) return "MONEY";
        if (type == typeof(Percentage)) return "PERCENTAGE";
        if (type == typeof(Email)) return "EMAIL";
        if (type == typeof(Phone)) return "PHONE";
        if (type == typeof(GeoPoint)) return "GEOPOINT";
        return "UNKNOWN";
    }

    public override bool IsDBNull(int ordinal) => CurrentValue(ordinal) is null;

    public override object GetValue(int ordinal)
    {
        object? value = CurrentValue(ordinal);
        if (value is null)
        {
            return DBNull.Value;
        }
        // Copy binary so callers cannot mutate the buffered row.
        return value is byte[] bytes ? bytes.Clone() : value;
    }

    public override int GetValues(object[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        int count = Math.Min(values.Length, FieldCount);
        for (int i = 0; i < count; i++)
        {
            values[i] = GetValue(i);
        }
        return count;
    }

    public override bool GetBoolean(int ordinal)
        => ValueConversion.AsBoolean(RequireValue(ordinal));

    public override byte GetByte(int ordinal)
        => ValueConversion.AsByte(RequireValue(ordinal));

    public override short GetInt16(int ordinal)
        => ValueConversion.AsInt16(RequireValue(ordinal));

    public override int GetInt32(int ordinal)
        => ValueConversion.AsInt32(RequireValue(ordinal));

    public override long GetInt64(int ordinal)
        => ValueConversion.AsInt64(RequireValue(ordinal));

    public override float GetFloat(int ordinal)
        => ValueConversion.AsSingle(RequireValue(ordinal));

    public override double GetDouble(int ordinal)
        => ValueConversion.AsDouble(RequireValue(ordinal));

    public override decimal GetDecimal(int ordinal)
        => ValueConversion.AsDecimal(RequireValue(ordinal));

    public override string GetString(int ordinal)
        => ValueConversion.AsString(RequireValue(ordinal));

    /// <summary>UTC DateTime (timestamps are stored/sent in UTC).</summary>
    public override DateTime GetDateTime(int ordinal)
        => ValueConversion.AsDateTime(RequireValue(ordinal));

    public override Guid GetGuid(int ordinal)
        => ValueConversion.AsGuid(RequireValue(ordinal));

    public override char GetChar(int ordinal)
    {
        string text = GetCharsSource(ordinal);
        if (text.Length == 0)
        {
            throw new InvalidCastException(
                $"Column '{GetName(ordinal)}' is an empty string.");
        }
        return text[0];
    }

    private string GetCharsSource(int ordinal)
    {
        object value = RequireValue(ordinal);
        return value switch
        {
            string s => s,
            Json json => json.Value,
            Email email => email.Value,
            Phone phone => phone.Value,
            _ => throw new InvalidCastException(
                $"Column '{GetName(ordinal)}' is {value.GetType().Name}, "
                + "not text."),
        };
    }

    public override long GetChars(
        int ordinal, long dataOffset, char[]? buffer, int bufferOffset,
        int length)
    {
        string text = GetCharsSource(ordinal);
        if (buffer is null)
        {
            return text.Length;
        }
        if (dataOffset < 0 || dataOffset > text.Length)
        {
            throw new ArgumentOutOfRangeException(nameof(dataOffset));
        }
        int count = Math.Min(length, text.Length - (int)dataOffset);
        count = Math.Min(count, buffer.Length - bufferOffset);
        if (count < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(bufferOffset));
        }
        text.CopyTo((int)dataOffset, buffer, bufferOffset, count);
        return count;
    }

    public override long GetBytes(
        int ordinal, long dataOffset, byte[]? buffer, int bufferOffset,
        int length)
    {
        object value = RequireValue(ordinal);
        if (value is not byte[] bytes)
        {
            throw new InvalidCastException(
                $"Column '{GetName(ordinal)}' is {value.GetType().Name}, "
                + "not binary.");
        }
        if (buffer is null)
        {
            return bytes.Length;
        }
        if (dataOffset < 0 || dataOffset > bytes.Length)
        {
            throw new ArgumentOutOfRangeException(nameof(dataOffset));
        }
        int count = Math.Min(length, bytes.Length - (int)dataOffset);
        count = Math.Min(count, buffer.Length - bufferOffset);
        if (count < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(bufferOffset));
        }
        Array.Copy(bytes, dataOffset, buffer, bufferOffset, count);
        return count;
    }

    /// <summary>
    /// Typed access with the same conversions as the typed getters.
    /// NULL returns default for reference/Nullable types and
    /// DBNull.Value for T=object; it throws for non-nullable value
    /// types. Semantic types (Money, DateOnly, ...) are returned as-is.
    /// </summary>
    public override T GetFieldValue<T>(int ordinal)
    {
        object? value = CurrentValue(ordinal);
        if (value is null)
        {
            if (typeof(T) == typeof(object))
            {
                return (T)(object)DBNull.Value;
            }
            if (!typeof(T).IsValueType
                || Nullable.GetUnderlyingType(typeof(T)) is not null)
            {
                return default!;
            }
            throw new SqlNullValueException(
                $"Column '{GetName(ordinal)}' is NULL.");
        }
        Type target = Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T);
        object converted;
        if (target == typeof(object) || target == value.GetType())
        {
            converted = value is byte[] bytes ? bytes.Clone() : value;
        }
        else if (target == typeof(bool)) converted = GetBoolean(ordinal);
        else if (target == typeof(byte)) converted = GetByte(ordinal);
        else if (target == typeof(short)) converted = GetInt16(ordinal);
        else if (target == typeof(int)) converted = GetInt32(ordinal);
        else if (target == typeof(long)) converted = GetInt64(ordinal);
        else if (target == typeof(float)) converted = GetFloat(ordinal);
        else if (target == typeof(double)) converted = GetDouble(ordinal);
        else if (target == typeof(decimal)) converted = GetDecimal(ordinal);
        else if (target == typeof(string)) converted = GetString(ordinal);
        else if (target == typeof(DateTime)) converted = GetDateTime(ordinal);
        else if (target == typeof(Guid)) converted = GetGuid(ordinal);
        else if (target == typeof(ulong) && ValueConversion.IsNumeric(value))
        {
            converted = Convert.ToUInt64(
                value, System.Globalization.CultureInfo.InvariantCulture);
        }
        else if (target.IsInstanceOfType(value))
        {
            converted = value;
        }
        else
        {
            throw new InvalidCastException(
                $"Cannot read column '{GetName(ordinal)}' "
                + $"({value.GetType().Name}) as {typeof(T).Name}.");
        }
        return (T)converted;
    }

    /// <summary>
    /// Basic schema table with the standard ADO.NET columns. The wire
    /// protocol carries no column metadata, so sizes/precision/keys/
    /// base-table info are unknown (DBNull / -1 / false) and DataType
    /// is inferred from values (see GetFieldType). AllowDBNull is
    /// reported true because nullability is not known client-side.
    /// </summary>
    public override DataTable GetSchemaTable()
    {
        var table = new DataTable("SchemaTable");
        table.Columns.Add("ColumnName", typeof(string));
        table.Columns.Add("ColumnOrdinal", typeof(int));
        table.Columns.Add("ColumnSize", typeof(int));
        table.Columns.Add("NumericPrecision", typeof(short));
        table.Columns.Add("NumericScale", typeof(short));
        table.Columns.Add("IsUnique", typeof(bool));
        table.Columns.Add("IsKey", typeof(bool));
        table.Columns.Add("BaseCatalogName", typeof(string));
        table.Columns.Add("BaseColumnName", typeof(string));
        table.Columns.Add("BaseSchemaName", typeof(string));
        table.Columns.Add("BaseTableName", typeof(string));
        table.Columns.Add("DataType", typeof(Type));
        table.Columns.Add("AllowDBNull", typeof(bool));
        table.Columns.Add("ProviderType", typeof(int));
        table.Columns.Add("IsAliased", typeof(bool));
        table.Columns.Add("IsExpression", typeof(bool));
        table.Columns.Add("IsIdentity", typeof(bool));
        table.Columns.Add("IsAutoIncrement", typeof(bool));
        table.Columns.Add("IsRowVersion", typeof(bool));
        table.Columns.Add("IsHidden", typeof(bool));
        table.Columns.Add("IsLong", typeof(bool));
        table.Columns.Add("IsReadOnly", typeof(bool));

        for (int i = 0; i < FieldCount; i++)
        {
            Type fieldType = GetFieldType(i);
            DataRow row = table.NewRow();
            row["ColumnName"] = GetName(i);
            row["ColumnOrdinal"] = i;
            row["ColumnSize"] = -1;
            row["NumericPrecision"] = DBNull.Value;
            row["NumericScale"] = DBNull.Value;
            row["IsUnique"] = false;
            row["IsKey"] = false;
            row["BaseCatalogName"] = DBNull.Value;
            row["BaseColumnName"] = GetName(i);
            row["BaseSchemaName"] = DBNull.Value;
            row["BaseTableName"] = DBNull.Value;
            row["DataType"] = fieldType;
            row["AllowDBNull"] = true;
            row["ProviderType"] = (int)ValueConversion.DbTypeForType(fieldType);
            row["IsAliased"] = false;
            row["IsExpression"] = false;
            row["IsIdentity"] = false;
            row["IsAutoIncrement"] = false;
            row["IsRowVersion"] = false;
            row["IsHidden"] = false;
            row["IsLong"] = false;
            row["IsReadOnly"] = false;
            table.Rows.Add(row);
        }
        return table;
    }
}
