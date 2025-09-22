"""add_updated_at_fields

Revision ID: fd518ad066c8
Revises: ann_remember_days
Create Date: 2025-09-21 20:45:57.301037

"""
from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision = 'fd518ad066c8'
down_revision = 'ann_remember_days'
branch_labels = None
depends_on = None


def upgrade():
    # 为需要同步的表添加updated_at字段
    # 注意：SiteSettings已有updated_at字段，跳过
    
    # User表添加updated_at字段
    with op.batch_alter_table('user', schema=None) as batch_op:
        batch_op.add_column(sa.Column('updated_at', sa.DateTime(), nullable=True))
    
    # Category表添加updated_at字段
    with op.batch_alter_table('category', schema=None) as batch_op:
        batch_op.add_column(sa.Column('updated_at', sa.DateTime(), nullable=True))
    
    # Website表添加updated_at字段
    with op.batch_alter_table('website', schema=None) as batch_op:
        batch_op.add_column(sa.Column('updated_at', sa.DateTime(), nullable=True))
    
    # Tag表添加updated_at字段
    with op.batch_alter_table('tag', schema=None) as batch_op:
        batch_op.add_column(sa.Column('updated_at', sa.DateTime(), nullable=True))
    
    # InvitationCode表添加updated_at字段
    with op.batch_alter_table('invitation_code', schema=None) as batch_op:
        batch_op.add_column(sa.Column('updated_at', sa.DateTime(), nullable=True))
    
    # Background表添加updated_at字段
    with op.batch_alter_table('background', schema=None) as batch_op:
        batch_op.add_column(sa.Column('updated_at', sa.DateTime(), nullable=True))
    
    # OperationLog表添加updated_at字段
    with op.batch_alter_table('operation_log', schema=None) as batch_op:
        batch_op.add_column(sa.Column('updated_at', sa.DateTime(), nullable=True))
    
    # DeadlinkCheck表添加updated_at字段
    with op.batch_alter_table('deadlink_check', schema=None) as batch_op:
        batch_op.add_column(sa.Column('updated_at', sa.DateTime(), nullable=True))
    
    # 为现有记录设置updated_at值为created_at或当前时间
    op.execute("""
        UPDATE user SET updated_at = created_at WHERE updated_at IS NULL
    """)
    
    op.execute("""
        UPDATE category SET updated_at = created_at WHERE updated_at IS NULL
    """)
    
    op.execute("""
        UPDATE website SET updated_at = created_at WHERE updated_at IS NULL
    """)
    
    op.execute("""
        UPDATE tag SET updated_at = created_at WHERE updated_at IS NULL
    """)
    
    op.execute("""
        UPDATE invitation_code SET updated_at = created_at WHERE updated_at IS NULL
    """)
    
    op.execute("""
        UPDATE background SET updated_at = created_at WHERE updated_at IS NULL
    """)
    
    op.execute("""
        UPDATE operation_log SET updated_at = created_at WHERE updated_at IS NULL
    """)
    
    op.execute("""
        UPDATE deadlink_check SET updated_at = checked_at WHERE updated_at IS NULL
    """)


def downgrade():
    # 删除添加的updated_at字段
    with op.batch_alter_table('deadlink_check', schema=None) as batch_op:
        batch_op.drop_column('updated_at')
    
    with op.batch_alter_table('operation_log', schema=None) as batch_op:
        batch_op.drop_column('updated_at')
    
    with op.batch_alter_table('background', schema=None) as batch_op:
        batch_op.drop_column('updated_at')
    
    with op.batch_alter_table('invitation_code', schema=None) as batch_op:
        batch_op.drop_column('updated_at')
    
    with op.batch_alter_table('tag', schema=None) as batch_op:
        batch_op.drop_column('updated_at')
    
    with op.batch_alter_table('website', schema=None) as batch_op:
        batch_op.drop_column('updated_at')
    
    with op.batch_alter_table('category', schema=None) as batch_op:
        batch_op.drop_column('updated_at')
    
    with op.batch_alter_table('user', schema=None) as batch_op:
        batch_op.drop_column('updated_at')
