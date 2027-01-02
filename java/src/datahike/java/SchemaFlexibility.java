package datahike.java;

import clojure.lang.Keyword;

/**
 * The name of {@link SchemaMode} in Datahike 0.8.
 *
 * @deprecated Use {@link SchemaMode}.
 */
@Deprecated
public enum SchemaFlexibility {
    /** {@link SchemaMode#OPEN}. */
    READ(Keywords.SCHEMA_READ),

    /** {@link SchemaMode#CLOSED}. */
    WRITE(Keywords.SCHEMA_WRITE);

    private final Keyword keyword;

    SchemaFlexibility(Keyword keyword) {
        this.keyword = keyword;
    }

    /**
     * Returns the Clojure keyword representation.
     *
     * @return the keyword for this schema flexibility mode
     */
    public Keyword toKeyword() {
        return keyword;
    }

    /**
     * Returns the string representation suitable for EDN/config maps.
     *
     * @return the string representation (e.g., ":read", ":write")
     */
    public String toEDNString() {
        return keyword.toString();
    }
}
