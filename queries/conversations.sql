-- name: InsertConversation :one
insert into conversations (
    id,
    owner_id,
    metadata,
    created_at
) values (
    @id,
    @owner_id,
    @metadata,
    coalesce(sqlc.narg('created_at')::timestamptz, now())
)
returning *;

-- name: GetConversation :one
select *
from conversations
where id = @id
  and owner_id = @owner_id;

-- Update is a whole-metadata replace: the Responses contract updates via POST.
-- name: UpdateConversationMetadata :one
update conversations
set metadata = @metadata
where id = @id
  and owner_id = @owner_id
returning *;

-- name: DeleteConversation :execrows
delete from conversations
where id = @id
  and owner_id = @owner_id;
