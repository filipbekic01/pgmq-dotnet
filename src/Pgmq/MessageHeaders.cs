using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Pgmq;

/// <summary>
/// The pgmq headers every message carries. All values are written as strings, so they read back the same whatever
/// the JSON converter makes of them. <see cref="TraceParent"/> and <see cref="TraceState"/> are the W3C trace context
/// of the sender, so the consumer's span joins the trace that published the message. <see cref="GroupId"/> is pgmq's
/// own FIFO group header, and <see cref="Custom"/> holds the application's headers.
/// </summary>
internal sealed record MessageHeaders(
    string MessageType,
    Guid? MessageId,
    int RedeliveryCount,
    string? TraceParent = null,
    string? TraceState = null,
    string? GroupId = null,
    IReadOnlyDictionary<string, string>? Custom = null)
{
    public const string GroupKey = "x-pgmq-group";
    private const string MessageTypeKey = "message-type";
    private const string MessageIdKey = "message-id";
    private const string RedeliveryCountKey = "redelivery-count";
    private const string TraceParentKey = "traceparent";
    private const string TraceStateKey = "tracestate";

    private static readonly HashSet<string> Reserved =
        new([MessageTypeKey, MessageIdKey, RedeliveryCountKey, TraceParentKey, TraceStateKey, GroupKey],
            StringComparer.Ordinal);

    private static readonly IReadOnlyDictionary<string, string> NoHeaders = new Dictionary<string, string>();

    /// <summary>The application's headers; empty when there are none.</summary>
    public IReadOnlyDictionary<string, string> CustomHeaders => Custom ?? NoHeaders;

    /// <summary>Fresh headers for a message sent now, under the current trace.</summary>
    public static MessageHeaders New(Type messageType, int redeliveryCount = 0, Guid? messageId = null,
        string? groupId = null, IReadOnlyDictionary<string, string>? custom = null)
    {
        Activity? current = Activity.Current;
        bool w3c = current is { IdFormat: ActivityIdFormat.W3C };

        if (custom is not null && custom.Keys.FirstOrDefault(Reserved.Contains) is { } reserved)
        {
            throw new ArgumentException($"The header \"{reserved}\" is Pgmq's own and cannot be set.", nameof(custom));
        }

        return new(MessageNames.Of(messageType), messageId ?? Guid.CreateVersion7(), redeliveryCount,
            w3c ? current!.Id : null, w3c ? current!.TraceStateString : null, groupId,
            custom is { Count: > 0 } ? new Dictionary<string, string>(custom, StringComparer.Ordinal) : null);
    }

    public IReadOnlyDictionary<string, object> ToDictionary()
    {
        Dictionary<string, object> headers = new()
        {
            [MessageTypeKey] = MessageType,
            [RedeliveryCountKey] = RedeliveryCount.ToString(CultureInfo.InvariantCulture),
        };

        foreach ((string key, string value) in CustomHeaders)
        {
            headers[key] = value;
        }

        if (GroupId is not null)
        {
            headers[GroupKey] = GroupId;
        }

        if (MessageId is { } messageId)
        {
            headers[MessageIdKey] = messageId.ToString();
        }

        if (TraceParent is not null)
        {
            headers[TraceParentKey] = TraceParent;
        }

        if (TraceState is not null)
        {
            headers[TraceStateKey] = TraceState;
        }

        return headers;
    }

    /// <summary>The headers of a message read off a queue, or null when it carries no message type.</summary>
    public static MessageHeaders? From(IReadOnlyDictionary<string, object>? headers)
    {
        if (headers is null || Read(headers, MessageTypeKey) is not { } messageType)
        {
            return null;
        }

        Dictionary<string, string>? custom = null;
        foreach ((string key, object value) in headers)
        {
            if (!Reserved.Contains(key) && Convert.ToString(value, CultureInfo.InvariantCulture) is { } text)
            {
                (custom ??= new(StringComparer.Ordinal))[key] = text;
            }
        }

        return new(
            messageType,
            Guid.TryParse(Read(headers, MessageIdKey), out Guid messageId) ? messageId : null,
            int.TryParse(Read(headers, RedeliveryCountKey), CultureInfo.InvariantCulture, out int count) ? count : 0,
            Read(headers, TraceParentKey),
            Read(headers, TraceStateKey),
            Read(headers, GroupKey),
            custom);
    }

    private static string? Read(IReadOnlyDictionary<string, object> headers, string key)
        => headers.TryGetValue(key, out object? value) ? Convert.ToString(value, CultureInfo.InvariantCulture) : null;
}

/// <summary>The name a message type travels under: <see cref="MessageNameAttribute"/>, or its full name.</summary>
internal static class MessageNames
{
    public static string Of(Type messageType)
        => messageType.GetCustomAttribute<MessageNameAttribute>()?.Name ?? messageType.FullName ?? messageType.Name;
}

/// <summary>The one JSON shape messages are written and read in.</summary>
internal sealed class MessageSerializer(JsonSerializerOptions options)
{
    /// <summary>The serializer with <see cref="NewDefaultOptions"/>.</summary>
    public static readonly MessageSerializer Default = new(NewDefaultOptions());

    /// <summary>
    /// Pgmq's own options, a new instance each time so a caller can change its copy: web defaults (camelCase names),
    /// enums as strings, and metadata properties read wherever they are in the object. PGMQ keeps a message as
    /// <c>jsonb</c>, which stores an object's keys in its own order, so a polymorphic type's discriminator does not
    /// come back first.
    /// </summary>
    public static JsonSerializerOptions NewDefaultOptions() => new(JsonSerializerDefaults.Web)
    {
        AllowOutOfOrderMetadataProperties = true,
        Converters = { new JsonStringEnumConverter() },
    };

    public string Serialize(object message, Type messageType)
        => JsonSerializer.Serialize(message, messageType, options);

    public object Deserialize(string json, Type messageType)
        => JsonSerializer.Deserialize(json, messageType, options)
           ?? throw new JsonException($"A message of type {messageType.FullName} deserialized to null.");
}
