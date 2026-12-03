using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Pgmq.Tests;

public sealed class MessageHeadersTests
{
    [Fact]
    public void Headers_Should_read_back_as_written()
    {
        MessageHeaders written = new("orders.created", Guid.CreateVersion7(), 3,
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "vendor=value");

        MessageHeaders? read = MessageHeaders.From(written.ToDictionary());

        Assert.Equal(written, read);
    }

    [Fact]
    public void A_group_and_custom_headers_Should_read_back_as_written()
    {
        MessageHeaders written = MessageHeaders.New(typeof(Pinned), groupId: "g1",
            custom: new Dictionary<string, string> { ["tenant"] = "acme" });

        MessageHeaders? read = MessageHeaders.From(written.ToDictionary());

        Assert.Equal("g1", read?.GroupId);
        Assert.Equal("acme", read?.CustomHeaders["tenant"]);
        Assert.Single(read!.CustomHeaders);
    }

    [Fact]
    public void Headers_without_a_message_type_Should_not_read()
    {
        Assert.Null(MessageHeaders.From(null));
        Assert.Null(MessageHeaders.From(new Dictionary<string, object> { ["message-id"] = Guid.NewGuid().ToString() }));
    }

    [Fact]
    public void New_headers_Should_carry_the_current_trace()
    {
        using Activity activity = new Activity("publishing").SetIdFormat(ActivityIdFormat.W3C).Start();

        MessageHeaders headers = MessageHeaders.New(typeof(Pinned));

        Assert.Equal(activity.Id, headers.TraceParent);
        Assert.Equal("pinned", headers.MessageType);
        Assert.NotNull(headers.MessageId);
        Assert.Equal(0, headers.RedeliveryCount);
    }

    [Fact]
    public void A_message_name_Should_be_its_full_name_unless_pinned()
    {
        Assert.Equal(typeof(Unpinned).FullName, MessageNames.Of(typeof(Unpinned)));
        Assert.Equal("pinned", MessageNames.Of(typeof(Pinned)));
    }

    [Fact]
    public void A_message_Should_round_trip_through_the_serializer()
    {
        Unpinned message = new(42, "text", Kind.Second);

        object back = MessageSerializer.Default.Deserialize(MessageSerializer.Default.Serialize(message, typeof(Unpinned)),
            typeof(Unpinned));

        Assert.Equal(message, back);
    }

    [Fact]
    public void A_polymorphic_message_Should_be_read_with_its_discriminator_out_of_place()
    {
        // What jsonb hands back: it orders an object's keys itself, shortest first.
        const string stored = """{"id":7,"$type":"circle","radius":2}""";

        object back = MessageSerializer.Default.Deserialize(stored, typeof(Shape));

        Assert.Equal(new Circle(7, 2), back);
    }

    [Fact]
    public void A_serializer_Should_write_and_read_with_the_options_it_was_given()
    {
        MessageSerializer serializer = new(new() { PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower });

        string json = serializer.Serialize(new Unpinned(42, "text", Kind.Second), typeof(Unpinned));

        Assert.Equal("""{"number":42,"text":"text","kind":1}""", json);
        Assert.Equal(new Unpinned(42, "text", Kind.Second), serializer.Deserialize(json, typeof(Unpinned)));
    }

    [MessageName("pinned")]
    public sealed record Pinned;

    [JsonPolymorphic]
    [JsonDerivedType(typeof(Circle), "circle")]
    public abstract record Shape(int Id);

    public sealed record Circle(int Id, int Radius) : Shape(Id);

    public sealed record Unpinned(int Number, string Text, Kind Kind);

    public enum Kind
    {
        First,
        Second,
    }
}
