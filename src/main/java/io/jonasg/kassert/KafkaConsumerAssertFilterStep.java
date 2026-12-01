package io.jonasg.kassert;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.function.Consumer;
import java.util.function.Predicate;

/// Narrows the records an assertion is applied to.
public interface KafkaConsumerAssertFilterStep<K, V> {

    /// Restricts the assertion to records matching the given predicate.
    /// Can be chained; multiple filters are combined with a logical AND.
    KafkaConsumerAssertFilterStep<K, V> filter(Predicate<ConsumerRecord<K, V>> predicate);

    /// Asserts that the consumer receives at least one record matching the [filter]
    /// that
    /// satisfies the given assertion.
    /// Passes as soon as such a record is observed; fails once the deadline is
    /// reached.
    void anySatisfy(Consumer<ConsumerRecord<K, V>> assertion);

    /// Asserts that every record matching the [#filter] satisfies the given
    /// assertion.
    /// Each poll re-checks all records accumulated so far; passes as soon as they
    /// all
    /// satisfy, and fails once the deadline is reached or no records were observed.
    void allSatisfy(Consumer<ConsumerRecord<K, V>> assertion);

    /// Asserts that no record matching the [filter] satisfies the given assertion.
    /// Fails as soon as a violating record is observed; passes once the deadline is
    /// reached.
    void noneSatisfy(Consumer<ConsumerRecord<K, V>> assertion);

    /// Asserts that exactly {@code n} records match the [filter].
    /// Polls until the deadline is reached, then compares the number of matching records
    /// with {@code n}; fails otherwise.
    /// Throws [IllegalArgumentException] if {@code n} is negative.
    void hasCount(int n);

    /// Asserts that at least {@code n} records match the [filter].
    /// Passes as soon as {@code n} matching records are observed; fails once the deadline
    /// is reached with fewer.
    /// Throws [IllegalArgumentException] if {@code n} is negative.
    void hasAtLeast(int n);
}
