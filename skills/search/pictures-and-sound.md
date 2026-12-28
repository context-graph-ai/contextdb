# You have a photo or a recording

`$photo` and `$recording` are vectors that the application makes, each with the model that made the column. A distance between vectors of
two different models means nothing, so a photo is compared with pictures and a recording with sounds.

```sql
CREATE TABLE sightings (
  id INTEGER PRIMARY KEY, visit_id INTEGER, at TIMESTAMP, note TEXT, face VECTOR(384), sound VECTOR(384)
);
CREATE INDEX sightings_words ON sightings USING words (note);
CREATE TABLE sounds (id INTEGER PRIMARY KEY, visit_id INTEGER, sound VECTOR(384));
```

`note` holds what a camera or a model said about the picture, such as "a red van stopped at the gate".

```sql
-- "Every time this man was here." 0.15 is near enough for this model; another model has another number.
SELECT id, at FROM sightings WHERE face <=> $photo < 0.15 ORDER BY at;
-- "The man in this photo, I think with a ladder." A picture and words. If the ladder is a must, write WHERE note @@ 'ladder'.
SELECT id, at, note FROM sightings ORDER BY best_match(face <=> $photo, note <@> 'ladder') LIMIT 5;
-- "Looks like this and sounds like this." Two vectors of two models.
SELECT id, at FROM sightings ORDER BY best_match(face <=> $photo, sound <=> $recording) LIMIT 5;
-- "The red van on the evening of the 24th." No photo at hand: the words that were saved with the picture find it.
SELECT id, at, note FROM sightings WHERE at >= '2026-12-24T17:00:00Z' AND at < '2026-12-25T00:00:00Z'
ORDER BY note <@> 'red van' LIMIT 5;
-- "More like sighting 7." Its own picture is the photo.
SELECT id, at FROM sightings WHERE id <> 7 ORDER BY face <=> (SELECT face FROM sightings WHERE id = 7) LIMIT 5;
```

A sighting without a sound stays in the order of the two vectors, and gets nothing for the sound.
<!-- enforced by: best_match.sql -->

## Picture and sound in two tables

A `JOIN` says which belong together. A search over a `JOIN` reads every row that passes `WHERE`: narrow it there, by a span of time or a fact.

```sql
SELECT s.id, s.at FROM sightings s LEFT JOIN sounds m ON m.visit_id = s.visit_id
WHERE s.at >= '2026-12-24T00:00:00Z' AND s.at < '2026-12-25T00:00:00Z'
ORDER BY best_match(s.face <=> $photo, m.sound <=> $recording) LIMIT 5;
```
<!-- enforced by: an_order_of_clues_says_how_many_they_are_and_why_every_row_is_read -->
